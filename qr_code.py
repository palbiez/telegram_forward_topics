#!/usr/bin/env python3
"""Authorize a Telethon user session via Telegram QR login."""

import asyncio

import qrcode
from telethon import TelegramClient

from tgd_config import api_hash, api_id, session


async def main() -> None:
    client = TelegramClient(session or "user_session", api_id, api_hash)
    await client.connect()

    if not await client.is_user_authorized():
        qr_login = await client.qr_login()
        print("\nScan the QR code in Telegram: Settings -> Devices -> Link Desktop Device\n")

        qr_img = qrcode.QRCode(border=1)
        qr_img.add_data(qr_login.url)
        qr_img.make(fit=True)

        for row in qr_img.get_matrix():
            print("".join("██" if cell else "  " for cell in row))

        await qr_login.wait()

    me = await client.get_me()
    print(f"\nLogged in as {getattr(me, 'first_name', 'unknown')} ({getattr(me, 'id', 'unknown')})")
    await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
