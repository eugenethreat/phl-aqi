import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager

import httpx
import uvicorn
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.templating import Jinja2Templates
from openaq import AsyncOpenAQ

from dotenv import load_dotenv
load_dotenv()


def _configure_logging():
    env = os.environ.get("ENV", "development")
    level = logging.DEBUG if env == "development" else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s  %(levelname)-8s  %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )


_configure_logging()
logger = logging.getLogger("airmonitors")


class Config:
    SECRET_KEY = os.environ.get("SECRET_KEY", "dev-secret-key")
    PURPLEAIR_API_KEY = os.environ.get("PURPLEAIR_API_KEY", "")
    OPENAQ_API_KEY = os.environ.get("OPENAQ_API_KEY", "")


class DevelopmentConfig(Config):
    DEBUG = True


class ProductionConfig(Config):
    DEBUG = False


class TestingConfig(Config):
    TESTING = True
    DEBUG = True


config = {
    "development": DevelopmentConfig,
    "production": ProductionConfig,
    "testing": TestingConfig,
    "default": DevelopmentConfig,
}


def validate_config():
    if Config.SECRET_KEY == "dev-secret-key":
        logger.warning("SECRET_KEY is using the insecure default — set it in environment")
    if not Config.PURPLEAIR_API_KEY:
        logger.warning("PURPLEAIR_API_KEY is not set — PurpleAir requests will fail")


PURPLEAIR_SENSORS = [
    {"name": "The Lighthouse", "index": 159037},
    {"name": "Caribe Tower", "index": 196045},
    {"name": "Lillian Marrero", "index": 196097},
    {"name": "Somerset Villas", "index": 159495},
    {"name": "First Stop Recovery", "index": 180975},
    {"name": "Charles Library", "index": 120689},
    {"name": "Las Parcelas", "index": 159503},
    {"name": "Raices", "index": 157071},
    {"name": "WKM", "index": 265525},
    {"name": "NSNP South", "index": 159559},
    {"name": "Sara Palmer", "index": 180853},
    {"name": "Waterloo", "index": 159323},
    {"name": "Henry", "index": 180893},
]

# OpenAQ provider ID for Clarity
OPENAQ_CLARITY_PROVIDER_ID = 166
# Center of the Philadelphia sensor network
PHILLY_CENTER = "39.8191,-75.1385"
PHILLY_RADIUS_M = 25000

# Simple in-memory cache so we don't hammer OpenAQ on every page load
_clarity_cache: dict = {"data": None, "ts": 0.0}
CLARITY_CACHE_TTL = 300  # seconds


@asynccontextmanager
async def lifespan(app: FastAPI):
    validate_config()
    logger.info("Application startup complete")
    yield
    logger.info("Application shutdown complete")


app = FastAPI(lifespan=lifespan)
templates = Jinja2Templates(directory="templates")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/")
async def index(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})


@app.get("/api/sensors")
async def get_sensors():
    show_only = "|".join(str(s["index"]) for s in PURPLEAIR_SENSORS)
    name_by_index = {s["index"]: s["name"] for s in PURPLEAIR_SENSORS}

    async with httpx.AsyncClient() as client:
        resp = await client.get(
            "https://api.purpleair.com/v1/sensors",
            headers={"X-API-Key": Config.PURPLEAIR_API_KEY},
            params={
                "fields": "name,latitude,longitude,pm2.5_10minute",
                "show_only": show_only,
            },
            timeout=10.0,
        )
        resp.raise_for_status()
        data = resp.json()

    fields = data["fields"]
    result = []
    for row in data.get("data", []):
        d = dict(zip(fields, row))
        idx = d.get("sensor_index")
        result.append({
            "name": name_by_index.get(idx, d.get("name", "Unknown")),
            "sensor_index": idx,
            "lat": d.get("latitude"),
            "lon": d.get("longitude"),
            "pm25": d.get("pm2.5_10minute"),
            "source": "purpleair",
        })

    return result


@app.get("/api/clarity-sensors")
async def get_clarity_sensors():
    """
    Returns Clarity sensor locations and latest PM2.5 readings sourced from OpenAQ.

    OpenAQ aggregates ~63 Clarity sensors in the Philadelphia area under provider ID 166.
    Results are cached for 5 minutes. Latest values are embedded in the locations.list()
    response, so only one API call is needed.
    """
    now = time.monotonic()
    if _clarity_cache["data"] is not None and now - _clarity_cache["ts"] < CLARITY_CACHE_TTL:
        return _clarity_cache["data"]

    api_key = Config.OPENAQ_API_KEY or None  # SDK expects None, not empty string

    async def fetch_latest(loc, client) -> tuple:
        try:
            latest = await client.locations.latest(loc.id)
            value = latest.results[0].value if latest.results else None
            return loc, value
        except Exception:
            return loc, None

    async with AsyncOpenAQ(api_key=api_key) as client:
        locations_resp = await client.locations.list(
            providers_id=OPENAQ_CLARITY_PROVIDER_ID,
            coordinates=(39.8191, -75.1385),
            radius=PHILLY_RADIUS_M,
            limit=100,
        )
        pairs = await asyncio.gather(
            *[fetch_latest(loc, client) for loc in locations_resp.results]
        )

    result = [
        {
            "name": loc.name,
            "sensor_index": loc.id,
            "lat": loc.coordinates.latitude,
            "lon": loc.coordinates.longitude,
            "pm25": pm25,
            "source": "clarity",
        }
        for loc, pm25 in pairs
    ]

    _clarity_cache["data"] = result
    _clarity_cache["ts"] = now
    return result


if __name__ == "__main__":
    env = os.environ.get("ENV", "default")
    debug = config[env].DEBUG
    uvicorn.run("main:app", reload=debug)
