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
    # --------------------------------------------------------------------- #
    #  SORTING WITH PAGINATION
    # --------------------------------------------------------------------- #

    async def sort_tv_shows(
        self, sort_params: List[Tuple[str, str]], page: int, page_size: int
    ) -> dict:
        """Return paginated TV shows sorted by specified fields."""
        await self._ensure_connection()

        skip = (page - 1) * page_size
        sort_criteria = [(field, ASCENDING if direction == "asc" else DESCENDING) for field, direction in sort_params]

        pipeline = [
            {"$sort": dict(sort_criteria)},
            {
                "$facet": {
                    "metadata": [{"$count": "total_count"}],
                    "data": [{"$skip": skip}, {"$limit": page_size}],
                }
            },
        ]

        try:
            result = await self.tv_collection.aggregate(pipeline).to_list(1)
            total_count = result[0]["metadata"][0]["total_count"] if result and result[0]["metadata"] else 0

            tv_docs = [self._convert_object_id(doc) for doc in result[0]["data"]] if result else []
            sorted_shows = [TVShowSchema(**doc) for doc in tv_docs]

            return {"total_count": total_count, "tv_shows": sorted_shows}
        except Exception as e:
            LOGGER.error(f"Error sorting TV shows: {e}")
            return {"total_count": 0, "tv_shows": []}

    async def sort_movies(
        self, sort_params: List[Tuple[str, str]], page: int, page_size: int
    ) -> dict:
        """Return paginated movies sorted by specified fields."""
        await self._ensure_connection()

        skip = (page - 1) * page_size
        sort_criteria = [(field, ASCENDING if direction == "asc" else DESCENDING) for field, direction in sort_params]

        pipeline = [
            {"$sort": dict(sort_criteria)},
            {
                "$facet": {
                    "metadata": [{"$count": "total_count"}],
                    "data": [{"$skip": skip}, {"$limit": page_size}],
                }
            },
        ]

        try:
            result = await self.movie_collection.aggregate(pipeline).to_list(1)
            total_count = result[0]["metadata"][0]["total_count"] if result and result[0]["metadata"] else 0

            movie_docs = [self._convert_object_id(doc) for doc in result[0]["data"]] if result else []
            sorted_movies = [MovieSchema(**doc) for doc in movie_docs]

            return {"total_count": total_count, "movies": sorted_movies}
        except Exception as e:
            LOGGER.error(f"Error sorting movies: {e}")
            return {"total_count": 0, "movies": []}

    # --------------------------------------------------------------------- #
    #  SIMILAR MEDIA & SEARCH
    # --------------------------------------------------------------------- #

    async def find_similar_media(
        self, tmdb_id: int, media_type: str, page: int = 1, page_size: int = 10
    ) -> dict:
        """Find media sharing genre overlap, ordered by match count & rating."""
        await self._ensure_connection()

        collection = self.movie_collection if media_type == "movie" else self.tv_collection

        try:
            parent_media = await collection.find_one({"tmdb_id": tmdb_id})
            if not parent_media:
                raise HTTPException(status_code=404, detail="Media not found")

            parent_genres = parent_media.get("genres", [])
            if not parent_genres:
                return {"total_count": 0, "similar_media": []}

            skip = (page - 1) * page_size
            pipeline = [
                {
                    "$match": {
                        "tmdb_id": {"$ne": tmdb_id},
                        "genres": {"$in": parent_genres},
                    }
                },
                {
                    "$addFields": {
                        "genreMatchCount": {"$size": {"$setIntersection": ["$genres", parent_genres]}}
                    }
                },
                {"$sort": {"genreMatchCount": -1, "rating": -1}},
                {
                    "$facet": {
                        "metadata": [{"$count": "total_count"}],
                        "data": [{"$skip": skip}, {"$limit": page_size}],
                    }
                },
            ]

            result = await collection.aggregate(pipeline).to_list(1)
            total_count = result[0]["metadata"][0]["total_count"] if result and result[0]["metadata"] else 0
            similar_media = [self._convert_object_id(doc) for doc in result[0]["data"]] if result else []

            return {"total_count": total_count, "similar_media": similar_media}
        except HTTPException:
            raise
        except Exception as e:
            LOGGER.error(f"Error finding similar media: {e}")
            return {"total_count": 0, "similar_media": []}

    async def search_documents(self, query: str, page: int, page_size: int) -> dict:
        """Fuzzy search by title or uploaded file name across movies & TV."""
        await self._ensure_connection()

        skip = (page - 1) * page_size
        words = query.split()
        regex_query = {"$regex": ".*" + ".*".join(words) + ".*", "$options": "i"}

        tv_pipeline = [
            {
                "$match": {
                    "$or": [{"title": regex_query}, {"seasons.episodes.telegram.name": regex_query}]
                }
            },
            {
                "$project": {
                    "_id": 1,
                    "tmdb_id": 1,
                    "title": 1,
                    "genres": 1,
                    "rating": 1,
                    "release_year": 1,
                    "poster": 1,
                    "backdrop": 1,
                    "description": 1,
                    "total_seasons": 1,
                    "total_episodes": 1,
                    "media_type": 1,
                }
            },
        ]

        movie_pipeline = [
            {
                "$match": {"$or": [{"title": regex_query}, {"telegram.name": regex_query}]}
            },
            {
                "$project": {
                    "_id": 1,
                    "tmdb_id": 1,
                    "title": 1,
                    "genres": 1,
                    "rating": 1,
                    "release_year": 1,
                    "poster": 1,
                    "backdrop": 1,
                    "description": 1,
                    "media_type": 1,
                }
            },
        ]

        try:
            tv_results = await self.tv_collection.aggregate(tv_pipeline + [{"$skip": skip}, {"$limit": page_size}]).to_list(None)
            movie_results = await self.movie_collection.aggregate(movie_pipeline + [{"$skip": skip}, {"$limit": page_size}]).to_list(None)

            combined = tv_results + movie_results
            combined = [self._convert_object_id(doc) for doc in combined]

            return {"total_count": len(combined), "results": combined}
        except Exception as e:
            LOGGER.error(f"Error searching documents: {e}")
            return {"total_count": 0, "results": []}

    # --------------------------------------------------------------------- #
    #  DETAILS & QUALITY ENDPOINTS
    # --------------------------------------------------------------------- #

    async def get_media_details(
        self,
        tmdb_id: int,
        season_number: Optional[int] = None,
        episode_number: Optional[int] = None,
    ) -> Optional[dict]:
        """Return movie details or TV show / season / episode details."""
        await self._ensure_connection()

        try:
            # Episode-level
            if episode_number is not None and season_number is not None:
                tv_show = await self.tv_collection.find_one({"tmdb_id": tmdb_id})
                if not tv_show:
                    return None
                for season in tv_show.get("seasons", []):
                    if season.get("season_number") == season_number:
                        for episode in season.get("episodes", []):
                            if episode.get("episode_number") == episode_number:
                                details = self._convert_object_id(episode)
                                details.update(
                                    {
                                        "tmdb_id": tmdb_id,
                                        "type": "tv",
                                        "season_number": season_number,
                                        "episode_number": episode_number,
                                        "backdrop": episode.get("episode_backdrop"),
                                    }
                                )
                                return details
                return None

            # Season-level
            if season_number is not None:
                tv_show = await self.tv_collection.find_one({"tmdb_id": tmdb_id})
                if not tv_show:
                    return None
                for season in tv_show.get("seasons", []):
                    if season.get("season_number") == season_number:
                        details = self._convert_object_id(season)
                        details.update({"tmdb_id": tmdb_id, "type": "tv", "season_number": season_number})
                        return details
                return None

            # Whole show or movie
            tv_doc = await self.tv_collection.find_one({"tmdb_id": tmdb_id})
            if tv_doc:
                tv_doc = self._convert_object_id(tv_doc)
                tv_doc["type"] = "tv"
                return tv_doc

            movie_doc = await self.movie_collection.find_one({"tmdb_id": tmdb_id})
            if movie_doc:
                movie_doc = self._convert_object_id(movie_doc)
                movie_doc["type"] = "movie"
                return movie_doc

            return None
        except Exception as e:
            LOGGER.error(f"Error getting media details: {e}")
            return None

    async def get_quality_details(
        self,
        tmdb_id: int,
        quality: str,
        season: Optional[int] = None,
        episode: Optional[int] = None,
    ) -> List[Dict[str, str]]:
        """Return telegram id & filename pairs matching quality filter."""
        await self._ensure_connection()

        try:
            # Movie case
            if season is None:
                doc = await self.movie_collection.find_one({"tmdb_id": tmdb_id}, {"telegram": 1})
                if not doc:
                    return []
                return [
                    {"id": item["id"], "name": item["name"]}
                    for item in doc.get("telegram", [])
                    if item["quality"] == quality
                ]

            # TV show case
            doc = await self.tv_collection.find_one({"tmdb_id": tmdb_id}, {"seasons": 1})
            if not doc:
                return []

            results = []
            for s in doc.get("seasons", []):
                if s["season_number"] == season:
                    episodes = s.get("episodes", [])
                    if episode is not None:
                        episodes = [ep for ep in episodes if ep["episode_number"] == episode]

                    for ep in episodes:
                        results.extend(
                            [
                                {"id": t["id"], "name": t["name"]}
                                for t in ep.get("telegram", [])
                                if t["quality"] == quality
                            ]
                        )
            return results
        except Exception as e:
            LOGGER.error(f"Error getting quality details: {e}")
            return []

    # --------------------------------------------------------------------- #
    #  DELETE
    # --------------------------------------------------------------------- #

    async def delete_document(self, media_type: str, tmdb_id: int) -> bool:
        """Delete a movie or TV show document by tmdb_id."""
        await self._ensure_connection()

        try:
            if media_type == "mov":
                LOGGER.debug(f"Deleting movie with tmdb_id: {tmdb_id}")
                result = await self.movie_collection.delete_one({"tmdb_id": tmdb_id})
            else:
                LOGGER.debug(f"Deleting TV show with tmdb_id: {tmdb_id}")
                result = await self.tv_collection.delete_one({"tmdb_id": tmdb_id})

            if result.deleted_count > 0:
                LOGGER.info(f"{media_type} with tmdb_id {tmdb_id} deleted successfully.")
                return True

            LOGGER.info(f"No document found with tmdb_id {tmdb_id}.")
            return False
        except Exception as e:
            LOGGER.error(f"Error deleting document: {e}")
            return False

    # --------------------------------------------------------------------- #
    #  STATISTICS
    # --------------------------------------------------------------------- #

    async def get_movie_count(self) -> int:
        """Return total number of movie documents (for /stats command)."""
        await self._ensure_connection()
        return await self.movie_collection.count_documents({})

    async def get_tv_count(self) -> int:
        """Return total number of TV show documents (for /stats command)."""
        await self._ensure_connection()
        return await self.tv_collection.count_documents({})
    # --------------------------------------------------------------------- #
    #  PREMIUM USERS: CREATE, VERIFY, COUNT
    # --------------------------------------------------------------------- #

    async def create_premium_user(self, email: str, password: str, expiry_days: int):
        """
        Create a new premium user in premium_users collection.
        Password is hashed via bcrypt.
        """
        await self._ensure_connection()

        existing = await self.premium_users_collection.find_one({"email": email})
        if existing:
            raise Exception(f"Premium user with email {email} already exists.")

        # Hash the password
        hashed_password = pwd_ctx.hash(password)
        expires_at = datetime.utcnow() + timedelta(days=expiry_days)

        user_data = {
            "email": email,
            "password": hashed_password,
            "expires_at": expires_at,
            "created_at": datetime.utcnow()
        }
        await self.premium_users_collection.insert_one(user_data)

    async def verify_premium_user(self, email: str, password: str) -> bool:
        """
        Verify premium user credentials.
        Returns True on successful password+expiry match, False otherwise.
        """
        await self._ensure_connection()
        user = await self.premium_users_collection.find_one({"email": email})
        if not user or "password" not in user:
            return False
        try:
            pw_ok = pwd_ctx.verify(password, user["password"])
            time_ok = user["expires_at"] > datetime.utcnow() if "expires_at" in user else False
            return pw_ok and time_ok
        except Exception:
            return False

    async def get_premium_user_count(self) -> int:
        """Return total number of premium users in the DB."""
        await self._ensure_connection()
        return await self.premium_users_collection.count_documents({})

    async def delete_premium_user(self, email: str):
        """Manually delete a premium user, if needed."""
        await self._ensure_connection()
        await self.premium_users_collection.delete_one({"email": email})

# -------------------------------------------------------------------------- #
# You can put any additional helper utilities or methods needed for your app #
# -------------------------------------------------------------------------- #
