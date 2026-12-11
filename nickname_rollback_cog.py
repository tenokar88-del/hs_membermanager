"""
nickname_rollback_cog.py
음성채널에서 바꾼 닉네임을 이동/퇴장 시 자동으로 복구
"""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict

import asyncpg
import discord
from discord.ext import commands

log = logging.getLogger("voicebot")


class NicknameRollbackCog(commands.Cog):
    def __init__(self, bot: commands.Bot, pool: asyncpg.Pool, guild_id: int):
        self.bot = bot
        self.pool = pool
        self.guild_id = guild_id
        # 같은 유저의 이벤트가 연달아 와도 순서대로 처리
        self._locks: defaultdict[int, asyncio.Lock] = defaultdict(asyncio.Lock)

    # ── 이벤트 ────────────────────────────────────────────────────

    @commands.Cog.listener()
    async def on_voice_state_update(
        self,
        member: discord.Member,
        before: discord.VoiceState,
        after: discord.VoiceState,
    ):
        if member.bot or member.guild.id != self.guild_id:
            return
        if before.channel == after.channel:
            return  # 마이크/헤드셋, 화면공유 등

        async with self._locks[member.id]:
            try:
                if before.channel is None:  # 입장
                    await self._save(member)
                elif after.channel is None:  # 퇴장
                    await self._restore_and_delete(member)
                elif before.channel.category_id != after.channel.category_id:
                    await self._restore(member)  # 다른 카테고리로 이동
            except Exception:
                log.exception("닉네임 복구 처리 실패: user=%s", member.id)

    @commands.Cog.listener()
    async def on_ready(self):
        """봇이 꺼져 있는 동안 음성채널에서 나간 유저를 복구."""
        guild = self.bot.get_guild(self.guild_id)
        if guild is None or guild.unavailable:
            return
        try:
            rows = await self.pool.fetch("SELECT user_id FROM nickname_rollback_data")
            for row in rows:
                member = guild.get_member(row["user_id"])
                if member is None:
                    continue
                async with self._locks[member.id]:
                    if member.voice is None:
                        await self._restore_and_delete(member)
        except Exception:
            log.exception("시작 시 닉네임 복구 실패")

    # ── DB / 닉네임 처리 ──────────────────────────────────────────

    async def _save(self, member: discord.Member):
        # 이미 엔터티가 있으면(복구에 실패해 남은 것) 원래 닉네임을 덮어쓰지 않음.
        # 서버 닉네임이 없는 유저는 화면에 보이는 이름(display_name)을 저장.
        await self.pool.execute(
            """
            INSERT INTO nickname_rollback_data (user_id, nickname)
            SELECT $1::bigint, $2::text
            WHERE NOT EXISTS (
                SELECT 1 FROM nickname_rollback_data WHERE user_id = $1::bigint
            )
            """,
            member.id,
            member.display_name,
        )

    async def _restore(self, member: discord.Member) -> bool:
        """닉네임 복구. 엔터티를 지워도 되는 상태면 True."""
        row = await self.pool.fetchrow(
            "SELECT nickname FROM nickname_rollback_data WHERE user_id = $1",
            member.id,
        )
        if row is None:
            return False

        target = row["nickname"] or None  # None이면 서버 닉네임 제거
        if target == (member.global_name or member.name):
            target = None  # 기본 이름과 같으면 서버 닉네임 없이 복구
        if member.nick == target:
            return True  # 바뀐 게 없으면 디스코드 API 호출 안 함

        try:
            await member.edit(nick=target, reason="음성채널 닉네임 자동 복구")
        except discord.Forbidden:
            # 서버 소유자나 봇보다 높은 역할의 유저. 다시 해도 실패하므로 True
            log.warning("닉네임 변경 권한 없음: user=%s", member.id)
        except discord.NotFound:
            pass  # 이미 서버를 나간 유저
        except discord.HTTPException:
            log.exception("닉네임 변경 실패: user=%s", member.id)
            return False  # 일시적 오류일 수 있으니 엔터티 유지
        return True

    async def _restore_and_delete(self, member: discord.Member):
        if await self._restore(member):
            await self.pool.execute(
                "DELETE FROM nickname_rollback_data WHERE user_id = $1",
                member.id,
            )
