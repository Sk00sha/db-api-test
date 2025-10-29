class Writer:
    def __init__(self,spark,logger):
        self.spark = spark
        self.logger = logger

    def write_to_volume(self, json_response: dict, volume_path: str, file_name: str):
        """
        Writes a DataFrame into a Databricks Volume as a CSV file.
        Example path: /Volumes/catalog/schema/volume_name/data/
        """
        try:
            spark_df = self.spark.createDataFrame(json_response)

            full_path = f"{volume_path.rstrip('/')}/{file_name}"
            self.logger.info(f"Writing data to {full_path} as CSV")

            spark_df.write.mode("overwrite").option("header", "true").csv(full_path)

            self.logger.info(f"Successfully wrote CSV data to {full_path}")

        except Exception as e:
            self.logger.error(f"Failed to write CSV data to volume: {e}")
            raise

