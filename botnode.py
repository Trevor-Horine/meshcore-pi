# BotNode
#
# A lightweight mesh node that advertises as a CHAT device and can send
# direct messages to a configured contact. Intended as an alert bot —
# the Pi can send messages directly to your phone rather than posting to
# the room.
#
# The bot has its own identity (keypair) so it appears as a separate
# contact on the mesh. Your phone needs to have heard its advert at least
# once to add it as a contact and receive direct messages from it.
#
# config.toml:
#
#   devices = ["room", "bot"]
#
#   [device.bot]
#   name = "AlertBot"
#   alert_pubkey = "aabbccdd..."   # hex pubkey of your phone
#   contacts = "/home/trevor/meshcore-pi/bot_contacts.txt"
#   advert_interval = 300          # seconds between flood adverts (default 300)
#   socket = "/tmp/meshcore-alert.sock"   # Unix socket for sending alerts (default)

import asyncio
import os
import logging

import packet
from identity import SelfIdentity, AdvertType
from basicmesh import BasicMesh
from dispatch import Dispatch

logger = logging.getLogger(__name__)


class BotNode(BasicMesh):
    """
    A minimal mesh node that acts as an alert bot.
    Advertises as CHAT, learns contacts from received adverts,
    and sends direct messages to a configured pubkey on demand.
    """

    def __init__(self, me, ids, dispatcher, config):
        # BasicMesh requires a channels argument but the bot doesn't use them
        super().__init__(me, ids, channels=[], dispatcher=dispatcher)

        self.internalname = "Alert bot"

        self._alert_pubkey_hex = config.get('alert_pubkey', None)
        self._advert_interval  = int(config.get('advert_interval', 300))
        self._socket_path      = config.get('socket', '/tmp/meshcore-alert.sock')

        if self._alert_pubkey_hex:
            logger.info(f"Alert target pubkey: {self._alert_pubkey_hex[:8]}...")
        else:
            logger.warning("No alert_pubkey configured — send_alert will fail until one is set")

    # ------------------------------------------------------------------
    # Mesh receive handlers
    # ------------------------------------------------------------------

    async def rx_advert(self, rx_packet):
        """
        Learn contacts from adverts on the mesh.
        BasicMesh.rx_advert already adds them to the ids store and saves
        to the contacts file if FileIdentityStore is configured.
        """
        result = await super().rx_advert(rx_packet)
        if result:
            logger.debug(f"Bot learned contact: {rx_packet.advert.name}")
        return result

    async def rx_text(self, rx_packet):
        """
        Log any direct messages received by the bot (unexpected but harmless).
        """
        sender = rx_packet.source.name if rx_packet.source else "unknown"
        text = rx_packet.text.decode('utf-8', errors='replace')
        logger.info(f"Bot received text from {sender}: {text}")
        print(f"[bot] Message from {sender}: {text}")

    # ------------------------------------------------------------------
    # Alert sending
    # ------------------------------------------------------------------

    async def send_alert(self, text):
        """
        Send a direct message to the configured alert_pubkey.
        Falls back to logging if the pubkey isn't known yet.
        """
        from binascii import unhexlify
        
        if not self._alert_pubkey_hex:
            logger.error("send_alert: no alert_pubkey configured in [device.bot]")
            return

        try:
            pubkey_bytes = unhexlify(self._alert_pubkey_hex)
        except Exception:
            logger.error(f"send_alert: invalid alert_pubkey hex in config")
            return

        destination = self.ids.find_by_pubkey(pubkey_bytes)

        if destination is None:
            logger.warning(
                f"send_alert: {self._alert_pubkey_hex[:8]}... not in contacts yet. "
                f"Your phone needs to be heard on the mesh at least once. "
                f"Try sending a message or advert from your phone."
            )
            print(f"[bot] WARNING: alert target not found in contacts — is the phone on the mesh?")
            return

        if isinstance(text, str):
            text = text.encode('utf-8')
        if len(text) > packet.MC_Packet.MAX_TEXT_MESSAGE:
            text = text[:packet.MC_Packet.MAX_TEXT_MESSAGE]

        msg_packet = packet.MC_Text_Out(
            self.me,
            destination,
            text,
            packet.MC_Packet.TXT_TYPE_PLAIN
        )

        logger.info(f"Bot sending alert to {self._alert_pubkey_hex[:8]}...: {text.decode('utf-8', errors='replace')}")
        print(f"[bot] Sending alert: {text.decode('utf-8', errors='replace')}")

        success = await self.send_text_with_retries(msg_packet)

        if success:
            logger.info("Bot alert delivered successfully")
            print("[bot] Alert delivered")
        else:
            logger.warning("Bot alert failed — phone may be out of range")
            print("[bot] Alert failed — phone may be out of range")

    # ------------------------------------------------------------------
    # Unix socket listener
    # ------------------------------------------------------------------

    async def _socket_listener(self):
        """
        Listen on a Unix socket for alert text to send.
        Any process on the Pi can trigger an alert with:
            echo "Alert text" | nc -U /tmp/meshcore-alert.sock
        """
        if os.path.exists(self._socket_path):
            os.remove(self._socket_path)

        async def handle(reader, writer):
            try:
                data = await reader.read(200)
                text = data.decode('utf-8', errors='replace').strip()
                if text:
                    await self.send_alert(text)
            except Exception as e:
                logger.error(f"Bot socket handler error: {e}")
            finally:
                writer.close()

        server = await asyncio.start_unix_server(handle, path=self._socket_path)
        logger.info(f"Bot alert socket listening on {self._socket_path}")
        print(f"[bot] Alert socket ready at {self._socket_path}")
        async with server:
            await server.serve_forever()

    # ------------------------------------------------------------------
    # Periodic advert
    # ------------------------------------------------------------------

    async def _advert_loop(self):
        """
        Flood advert periodically so contacts on the mesh can find the bot.
        """
        
        if self._advert_interval == 0:
            logger.info("Bot adverts disabled")
            return

        while True:
            advert = packet.MC_Advert_Outgoing(self.me, flood=True)
            await self.transmit_packet(advert)
            logger.debug(f"Bot sent flood advert")
            await asyncio.sleep(self._advert_interval)

    # ------------------------------------------------------------------
    # Start
    # ------------------------------------------------------------------

    async def start(self):
        from aiotools import current_taskgroup

        await super().start()

        current_taskgroup.get().create_task(self._advert_loop(),    name="Bot advert loop")
        current_taskgroup.get().create_task(self._socket_listener(), name="Bot socket listener")

        logger.info(f"BotNode started: {self.me.name.decode(errors='replace')}")