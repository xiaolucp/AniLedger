from pydantic_settings import BaseSettings


class Config(BaseSettings):
    model_config = {"env_file": ".env", "env_file_encoding": "utf-8"}

    DATA_SOURCE: str = "csv"
    MAL_CSV_PATH: str = "data/raw/AnimeList.csv"

    FETCH_BATCH_SIZE: int = 100
    MATCH_BATCH_SIZE: int = 50

    DATABASE_URL: str = "sqlite:///ledger.db"

    FUZZY_HIGH_THRESHOLD: int = 85
    FUZZY_LOW_THRESHOLD: int = 70

    SPARQL_ENDPOINT: str = "https://query.wikidata.org/sparql"
    SPARQL_TIMEOUT: int = 30

    LOG_LEVEL: str = "INFO"
    LOG_FILE: str = "logs/aniledger.log"
