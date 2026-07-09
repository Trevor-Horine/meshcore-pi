# PiSugar charging monitor
#
# Polls the pisugar-server Unix socket for charging status and posts a
# room announcement when the charger is disconnected.
#
# Requires pisugar-server to be installed and running:
#   wget https://cdn.pisugar.com/release/pisugar-power-manager.sh
#   bash pisugar-power-manager.sh -c release
#
# Optional config.toml settings under [pisugar]:
#   socket   = "/tmp/pisugar-server.sock"  # default
#   interval = 30                           # poll interval in seconds (default: 30)
#   model    = "auto"                       # "auto", "v2", or "v3" (default: auto)
#
# The monitor detects the charging→not-charging transition and posts one
# announcement. It also posts the battery level at that moment so users
# know the state of the node.

import asyncio
import logging

logger = logging.getLogger(__name__)

PISUGAR_SOCK_DEFAULT = "/tmp/pisugar-server.sock"
POLL_INTERVAL_DEFAULT = 30  # seconds


async def _query(socket_path, command):
    """
    Send a single command to the pisugar-server socket and return the response.
    Returns None on any error (socket not ready, pisugar-server not running, etc.)
    """
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_unix_connection(socket_path),
            timeout=3.0
        )
        writer.write((command + '\n').encode())
        await writer.drain()
        response = await asyncio.wait_for(reader.read(256), timeout=3.0)
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
        return response.decode('utf-8', errors='replace').strip()
    except FileNotFoundError:
        logger.warning(f"PiSugar socket not found at {socket_path} — is pisugar-server running?")
        return None
    except asyncio.TimeoutError:
        logger.warning("PiSugar socket query timed out")
        return None
    except Exception as e:
        logger.warning(f"PiSugar socket error: {e}")
        return None


async def _detect_model(socket_path):
    """
    Auto-detect PiSugar model by trying the v3 command first, falling back to v2.
    Returns 'v3' or 'v2'.
    """
    response = await _query(socket_path, "get battery_power_plugged")
    if response and "battery_power_plugged:" in response:
        logger.info("PiSugar model detected: v3 (using battery_power_plugged)")
        return "v3"
    logger.info("PiSugar model detected: v2 (using battery_charging)")
    return "v2"


async def _is_charging(socket_path, model):
    """
    Query charging status. Returns True, False, or None if the query failed.
    """
    if model == "v3":
        response = await _query(socket_path, "get battery_power_plugged")
        if response is None:
            return None
        # Response format: "battery_power_plugged: true"
        return "true" in response.lower()
    else:
        response = await _query(socket_path, "get battery_charging")
        if response is None:
            return None
        # Response format: "battery_charging: true"
        return "true" in response.lower()


async def _get_battery_level(socket_path):
    """
    Query battery level percentage. Returns a string like "85%" or None on failure.
    """
    response = await _query(socket_path, "get battery")
    if response is None:
        return None
    try:
        # Response format: "battery: 85.3"
        value = response.split(":", 1)[1].strip()
        level = float(value)
        return f"{level:.0f}%"
    except (IndexError, ValueError):
        return None


async def pisugar_monitor(room, config=None):
    """
    Asyncio coroutine that polls PiSugar for charging status and posts a room
    announcement when the charger is disconnected.

    room:   Room instance (must have post_announcement method)
    config: meshcore-pi configuration object, or None to use defaults
    """
    if config is not None:
        socket_path = config.get('pisugar.socket', PISUGAR_SOCK_DEFAULT)
        interval    = int(config.get('pisugar.interval', POLL_INTERVAL_DEFAULT))
        model_cfg   = config.get('pisugar.model', 'auto')
        low_battery_pct = float(config.get('pisugar.low_battery', 30))
    else:
        socket_path = PISUGAR_SOCK_DEFAULT
        interval    = POLL_INTERVAL_DEFAULT
        model_cfg   = 'auto'

    logger.info(f"PiSugar monitor starting (socket={socket_path}, interval={interval}s)")

    # Wait a moment for pisugar-server to be ready before first poll
    await asyncio.sleep(5)

    # Detect model if set to auto
    if model_cfg == 'auto':
        model = await _detect_model(socket_path)
    else:
        model = model_cfg
        logger.info(f"PiSugar model set by config: {model}")

    was_charging = None  # None = unknown (startup state)
    low_battery_alerted = False

    while True:
        charging = await _is_charging(socket_path, model)

        if charging is None:
            # Query failed — pisugar-server may not be running yet, just wait
            logger.debug("PiSugar query failed, will retry")
            await asyncio.sleep(interval)
            continue

        if was_charging is None:
            # First successful read — set baseline without announcing
            logger.info(f"PiSugar initial state: {'charging' if charging else 'on battery'}")
            was_charging = charging

        elif was_charging and not charging:
            # Transition: was charging, now not charging → charger disconnected
            print("[pisugar] charger disconnected — firing alert")
            level = await _get_battery_level(socket_path)
            if level:
                msg = f"⚡ External power disconnected. Running on battery ({level})."
            else:
                msg = "⚡ External power disconnected. Running on battery."

            logger.info(f"PiSugar: charger disconnected — posting announcement: {msg}")
            try:
                reader, writer = await asyncio.open_unix_connection('/tmp/meshcore-alert.sock')
                writer.write(msg.encode('utf-8'))
                await writer.drain()
                writer.close()
            except Exception as e:
                logger.error(f"PiSugar: failed to send alert: {e}")
            was_charging = False

        elif not was_charging and charging:
            # Charger reconnected — update state silently, no announcement
            logger.info("PiSugar: charger reconnected, not announcing")
            was_charging = True
        
        if not charging and not low_battery_alerted:
            level_str = await _get_battery_level(socket_path)
            if level_str is not None:
                try:
                    level = float(level_str.replace('%', ''))
                    if level <= low_battery_pct:
                        msg = f"🔋 Battery low ({level_str}). Shutting down soon."
                        logger.info(f"PiSugar: low battery — sending alert")
                        try:
                            reader, writer = await asyncio.open_unix_connection('/tmp/meshcore-alert.sock')
                            writer.write(msg.encode('utf-8'))
                            await writer.drain()
                            writer.close()
                            low_battery_alerted = True    # only alert once per discharge cycle
                        except Exception as e:
                            logger.error(f"PiSugar: failed to send low battery alert: {e}")
                except ValueError:
                    pass

        await asyncio.sleep(interval)