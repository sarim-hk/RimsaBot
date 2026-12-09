import logging
import json
from bot import RimsaBot

if __name__ == "__main__":
    with open("config.json", "r") as f:
        cfg = json.load(f)
    
    # might have to update this logic depending on what the config holds in future
    optional = {
        "WATCHER_TOKEN",
        "SENDER_TOKEN",
        "STATS_DB_HOST",
        "STATS_DB_PORT",
        "STATS_DB_USER",
        "STATS_DB_PASSWORD",
        "STATS_DB_NAME",
    }
    if any(not v for k, v in cfg.items() if k not in optional):
        raise RuntimeError("Missing or invalid config values!")

    handler = logging.FileHandler(
        filename="discord.log",
        encoding="utf-8",
        mode="w"
    )

    bot = RimsaBot(cfg)
    bot.run(
        cfg["DISCORD_TOKEN"],
        log_handler=handler,
        log_level=logging.INFO,
        root_logger=True,  # also capture utils.* (watcher / stream probe) logs
    )
