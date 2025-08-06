from datetime import datetime
from typing import Dict, List, Optional, Tuple, Union
from bson import ObjectId
from fastapi import HTTPException
import motor.motor_asyncio
from pydantic import ValidationError
from pymongo import ASCENDING, DESCENDING
import asyncio

from Backend.logger import LOGGER
from Backend.config import Telegram
from Backend.helper.encrypt import encode_string
from Backend.helper.modal import Episode, MovieSchema, QualityDetail, Season, TVShowSchema
from passlib.context import CryptContext

pwd_ctx = CryptContext(schemes=["bcrypt"], deprecated="auto")

def _id_str(obj_id):
    """Safely convert ObjectId to string for readable logging."""
    return str(obj_id) if obj_id else "unknown"

class Database:
    def __init__(self, connection_uri: str = Telegram.DATABASE, db_name: str = "projectS"):
        self._conn = None
        self.db = None
        self.tv_collection = None
        self.movie_collection = None
        self.deploy_config = None
        self.premium_users_collection = None  # ✅ NEW
        self.connection_uri = connection_uri
        self.db_name = db_name

    async def connect(self):
        """Establish a connection to MongoDB and ensure indexes."""
        try:
            if self._conn is not None:
                try:
                    self._conn.close()
                except Exception as e:
                    LOGGER.warning(f"Error closing existing connection: {e}")

            self._conn = motor.motor_asyncio.AsyncIOMotorClient(self.connection_uri)
            self.db = self._conn[self.db_name]

            # Assign collections
            self.tv_collection = self.db["tv"]
            self.movie_collection = self.db["movie"]
            self.deploy_config = self.db["deploy_config"]
            self.premium_users_collection = self.db["premium_users"]  # ✅ NEW

            # Set up indexes (idempotent)
            await self._setup_indexes()

            LOGGER.info("Database connection established")
        except Exception as e:
            LOGGER.error(f"Error connecting to the database: {e}")
            self._conn = None
            self.db = None
            self.tv_collection = None
            self.movie_collection = None
            self.deploy_config = None
            self.premium_users_collection = None

    async def disconnect(self):
        """Close Motor client safely (non-awaitable)."""
        try:
            if self._conn is not None:
                self._conn.close()
                LOGGER.info("Database connection closed")
        except Exception as e:
            LOGGER.error(f"Error closing database connection: {e}")
        finally:
            self._conn = None
            self.db = None
            self.tv_collection = None
            self.movie_collection = None
            self.deploy_config = None
            self.premium_users_collection = None

    async def _setup_indexes(self):
        """Ensure useful indexes exist for common query fields."""
        try:
            await self.movie_collection.create_index([("tmdb_id", ASCENDING)], unique=True)
            await self.tv_collection.create_index([("tmdb_id", ASCENDING)], unique=True)

            await self.movie_collection.create_index(
                [("title", ASCENDING), ("release_year", ASCENDING)]
            )
            await self.tv_collection.create_index(
                [("title", ASCENDING), ("release_year", ASCENDING)]
            )

            # ✅ TTL for premium users to auto-expire
            await self.premium_users_collection.create_index("expires_at", expireAfterSeconds=0)
            LOGGER.info("TTL index applied to premium_users collection (expires_at)")
        except Exception as e:
            LOGGER.warning(f"Index setup failed: {e}")

    @staticmethod
    def _convert_object_id(document: dict) -> dict:
        """Convert ObjectId to str (before encoding)."""
        if document and "_id" in document and isinstance(document["_id"], ObjectId):
            document["_id"] = str(document["_id"])
        return document

    async def _retry_db_operation(self, coro, retries: int = 3, delay: float = 1.0):
        """Retry transient DB operations."""
        last_exception = None
        for attempt in range(1, retries + 1):
            try:
                return await coro
            except Exception as e:
                last_exception = e
                LOGGER.error(f"DB operation failed (attempt {attempt}/{retries}): {e}")
                if attempt < retries:
                    await asyncio.sleep(delay)
        raise last_exception

    async def _ensure_connection(self):
        """Reconnect to DB if needed."""
        if self._conn is None or self.db is None:
            LOGGER.warning("DB not active, attempting to reconnect…")
            await self.connect()
            if self._conn is None:
                raise Exception("Failed to reconnect to DB")
    # --------------------------------------------------------------------- #
    #  INSERT / UPDATE OPERATIONS
    # --------------------------------------------------------------------- #

    async def update_tv_show(self, tv_show_data: TVShowSchema) -> Optional[ObjectId]:
        """Insert a new TV show or update an existing one (deep merge)."""
        await self._ensure_connection()

        try:
            tv_show_dict = tv_show_data.dict()
        except ValidationError as e:
            LOGGER.error(f"Validation error in update_tv_show: {e}")
            return None

        try:
            existing_media = await self.tv_collection.find_one(
                {
                    "$or": [
                        {"tmdb_id": tv_show_dict["tmdb_id"]},
                        {
                            "title": tv_show_dict["title"],
                            "release_year": tv_show_dict["release_year"],
                        },
                    ]
                }
            )
        except Exception as e:
            LOGGER.error(f"Error querying existing TV show: {e}")
            return None

        if not existing_media:
            try:
                res = await self._retry_db_operation(
                    self.tv_collection.insert_one(tv_show_dict)
                )
                LOGGER.debug(f"Inserted new TV show with _id: {res.inserted_id}")
                return res.inserted_id
            except Exception as e:
                LOGGER.error(f"Failed to insert TV show: {e}")
                return None

        updated = False
        try:
            for season in tv_show_dict["seasons"]:
                existing_season = next(
                    (s for s in existing_media["seasons"] if s["season_number"] == season["season_number"]),
                    None,
                )
                if existing_season:
                    for episode in season["episodes"]:
                        existing_episode = next(
                            (
                                e
                                for e in existing_season["episodes"]
                                if e["episode_number"] == episode["episode_number"]
                            ),
                            None,
                        )
                        if existing_episode:
                            for quality in episode["telegram"]:
                                existing_quality = next(
                                    (
                                        q
                                        for q in existing_episode["telegram"]
                                        if q["quality"] == quality["quality"]
                                    ),
                                    None,
                                )
                                if existing_quality:
                                    existing_quality.update(quality)
                                else:
                                    existing_episode["telegram"].append(quality)
                                updated = True
                        else:
                            existing_season["episodes"].append(episode)
                            updated = True
                else:
                    existing_media["seasons"].append(season)
                    updated = True

            if updated:
                existing_media["updated_on"] = datetime.utcnow()
                existing_media["languages"] = tv_show_dict["languages"]
                existing_media["rip"] = tv_show_dict["rip"]

                await self._retry_db_operation(
                    self.tv_collection.replace_one(
                        {"tmdb_id": tv_show_dict["tmdb_id"]}, existing_media
                    )
                )
            return existing_media["_id"]
        except Exception as e:
            LOGGER.error(f"Error updating TV show: {e}")
            return None

    async def update_movie(self, movie_data: MovieSchema) -> Optional[ObjectId]:
        """Insert a movie or update qualities if movie already exists."""
        await self._ensure_connection()
        if self.movie_collection is None:
            LOGGER.error("Movie collection not initialized. Call connect() first.")
            return None

        try:
            movie_dict = movie_data.dict()
        except ValidationError as e:
            LOGGER.error(f"Validation error in update_movie: {e}")
            return None

        try:
            existing_media = await self.movie_collection.find_one(
                {
                    "$or": [
                        {"tmdb_id": movie_dict["tmdb_id"]},
                        {
                            "title": movie_dict["title"],
                            "release_year": movie_dict["release_year"],
                        },
                    ]
                }
            )
        except Exception as e:
            LOGGER.error(f"Error querying existing movie: {e}")
            return None

        if not existing_media:
            try:
                res = await self._retry_db_operation(
                    self.movie_collection.insert_one(movie_dict)
                )
                return res.inserted_id
            except Exception as e:
                LOGGER.error(f"Failed to insert movie: {e}")
                return None

        updated = False
        try:
            for quality in movie_dict["telegram"]:
                existing_quality = next(
                    (q for q in existing_media["telegram"] if q["quality"] == quality["quality"]), None
                )
                if existing_quality:
                    existing_quality.update(quality)
                else:
                    existing_media["telegram"].append(quality)
                updated = True

            if updated:
                existing_media["updated_on"] = datetime.utcnow()
                existing_media["languages"] = movie_dict["languages"]
                existing_media["rip"] = movie_dict["rip"]

                await self._retry_db_operation(
                    self.movie_collection.replace_one(
                        {"tmdb_id": movie_dict["tmdb_id"]}, existing_media
                    )
                )
            return existing_media["_id"]
        except Exception as e:
            LOGGER.error(f"Error updating movie: {e}")
            return None

    async def insert_media(
        self,
        metadata_info: dict,
        hash: str,
        channel: int,
        msg_id: int,
        size: str,
        name: str,
    ) -> Optional[ObjectId]:
        """Entry point used by your bot to store media (movie or TV episode)."""
        try:
            encoded_string = await encode_string({"chat_id": channel, "msg_id": msg_id, "hash": hash})
        except Exception as e:
            LOGGER.error(f"Encoding string failed: {e}")
            return None

        try:
            if metadata_info["media_type"] == "movie":
                media = MovieSchema(
                    tmdb_id=metadata_info["tmdb_id"],
                    title=metadata_info["title"],
                    genres=metadata_info["genres"],
                    description=metadata_info["description"],
                    rating=metadata_info["rate"],
                    release_year=metadata_info["year"],
                    poster=metadata_info["poster"],
                    backdrop=metadata_info["backdrop"],
                    runtime=metadata_info["runtime"],
                    media_type=metadata_info["media_type"],
                    languages=metadata_info["languages"],
                    rip=metadata_info["rip"],
                    telegram=[
                        QualityDetail(
                            quality=metadata_info["quality"],
                            id=encoded_string,
                            name=name,
                            size=size,
                        )
                    ],
                )
                return await self.update_movie(media)

            # ----- TV branch -----
            tv_show = TVShowSchema(
                tmdb_id=metadata_info["tmdb_id"],
                title=metadata_info["title"],
                genres=metadata_info["genres"],
                description=metadata_info["description"],
                rating=metadata_info["rate"],
                release_year=metadata_info["year"],
                poster=metadata_info["poster"],
                backdrop=metadata_info["backdrop"],
                media_type=metadata_info["media_type"],
                status=metadata_info["status"],
                total_seasons=metadata_info["total_seasons"],
                total_episodes=metadata_info["total_episodes"],
                languages=metadata_info["languages"],
                rip=metadata_info["rip"],
                seasons=[
                    Season(
                        season_number=metadata_info["season_number"],
                        episodes=[
                            Episode(
                                episode_number=metadata_info["episode_number"],
                                title=metadata_info["episode_title"],
                                episode_backdrop=metadata_info["episode_backdrop"],
                                telegram=[
                                    QualityDetail(
                                        quality=metadata_info["quality"],
                                        id=encoded_string,
                                        name=name,
                                        size=size,
                                    )
                                ],
                            )
                        ],
                    )
                ],
            )
            return await self.update_tv_show(tv_show)

        except ValidationError as e:
            LOGGER.error(f"Validation error in insert_media: {e}")
            return None
        except Exception as e:
            LOGGER.error(f"Unexpected error in insert_media: {e}")
            return None
