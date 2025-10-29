from typing import Optional
from abc import ABC,abstractmethod
import requests
import logging
import time
from pyspark.sql.connect.session import SparkSession
import volumeWriter

class Ingestion(ABC):
    def __init__(self,base_url: str,headers: Optional[dict] ,max_retries: int,timeout: int,spark:SparkSession):
        self.base_url = base_url
        self.headers = headers
        self.max_retries = max_retries
        self.timeout = timeout
        logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
        self.logger = logging.getLogger(__name__)
        self.wait = 1
        self.writer = volumeWriter.Writer(spark,logger=self.logger)

    @abstractmethod
    def ingest(self):
        for attempt in range(1, self.max_retries + 1):
            try:
                self.logger.info(f"Fetching data from {self.base_url} (Attempt {attempt})")
                response = requests.get(url=self.base_url, headers=self.headers, timeout=self.timeout)

                if response.status_code in [429] + list(range(500, 600)):
                    raise requests.exceptions.RequestException(
                        f"Server error: {response.status_code} {response.text}"
                    )

                response.raise_for_status()

                return self.writer.write_to_volume(response.json(),"","output")

            except (requests.exceptions.Timeout, requests.exceptions.ConnectionError,
                    requests.exceptions.RequestException) as e:
                self.logger.warning(f"Attempt {attempt} failed: {e}. Retrying in {self.wait:.1f}s...")
                time.sleep(self.wait)
        self.logger.error(f"All {self.max_retries} retries failed for {self.base_url}")
        raise Exception(f"Failed to fetch data from {self.base_url} after {self.max_retries} retries.")


