import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.metrics.metric import Metrics
from apache_beam.transforms.util import Reshuffle
import time

import requests
import csv
import io
from datetime import datetime
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# Variables globales

INPUT_FILE = "raw/cities.csv"
OUTPUT_FILE = "raw/weather_results"

TARGET_DATE = "2025-01-15"
TARGET_HOUR = "14:00"

API_URL = "https://archive-api.open-meteo.com/v1/archive"


# Conversion CSV vers DICTIONNAIRE
def parse_city(line):

    city, latitude, longitude = next(
        csv.reader([line])
    )

    return {
        "city": city,
        "latitude": float(latitude),
        "longitude": float(longitude)
    }


# APPEL API OPEN-METEO
class GetWeather(beam.DoFn):
    def __init__(self):
        self.api_calls = Metrics.counter("OpenMeteo","api_calls")
        self.api_success = Metrics.counter("OpenMeteo","api_success")
        self.api_errors = Metrics.counter("OpenMeteo","api_errors")
        self.api_duration = Metrics.distribution("OpenMeteo","api_duration_ms")

    def setup(self):

        # Une session HTTP par instance de DoFn
        self.session = requests.Session()

        retry_strategy = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"]
        )

        adapter = HTTPAdapter(
            max_retries=retry_strategy
        )

        self.session.mount("https://", adapter)


    def process(self, city):

        # paramètres pour l'appel à l'API
        params = {
            "latitude": city["latitude"],
            "longitude": city["longitude"],
            "start_date": TARGET_DATE,
            "end_date": TARGET_DATE,
            "hourly": "temperature_2m",
            "timezone": "UTC"
        }

        # incrémente le compteur api_calls (décompte des appels API)
        self.api_calls.inc()

        try:

            # départ timer 
            start_time = time.perf_counter()

            # appel API
            response = self.session.get(
                API_URL,
                params=params,
                timeout=20
            )

            # calcul durée de l'appel
            duration = (time.perf_counter() - start_time) * 1000

            # mise à jour api_duration
            self.api_duration.update(int(duration))

            # levée des erreurs 4xx et 5xx
            response.raise_for_status()

            # convertion dic
            data = response.json()
            times = data["hourly"]["time"]
            temperatures = data["hourly"]["temperature_2m"]

            # incrémente le compteur api_success (décompte des appels API réussis)
            self.api_success.inc()

            target_datetime = (
                f"{TARGET_DATE}T{TARGET_HOUR}"
            )

            # Recherche de l'heure souhaitée
            if target_datetime not in times:
                raise ValueError(
                    f"Date/heure absente : {target_datetime}"
                )

            index = times.index(target_datetime)

            temperature = temperatures[index]

            # formatage dic retour
            yield {
                "city": city["city"],
                "latitude": city["latitude"],
                "longitude": city["longitude"],
                "datetime": target_datetime,
                "temperature": temperature,
                "status": "OK"
            }

        except Exception as error:

            # incrémente le compteur api_errors (décompte des appels API échoués)
            self.api_errors.inc()

            # On conserve la ville même en cas d'erreur
            yield {
                "city": city["city"],
                "latitude": city["latitude"],
                "longitude": city["longitude"],
                "datetime": f"{TARGET_DATE}T{TARGET_HOUR}",
                "temperature": None,
                "status": str(error)
            }

# Conversion en ligne csv
def format_csv(record):

    output = io.StringIO()

    writer = csv.writer(output)

    writer.writerow([
        record["city"],
        record["latitude"],
        record["longitude"],
        record["datetime"],
        record["temperature"],
        record["status"]
    ])

    return output.getvalue().strip()

# Pipeline
def run():

    options = PipelineOptions([
        "--s3_endpoint_url=http://rustfs:9000",
        "--s3_access_key_id=beamadmin",
        "--s3_secret_access_key=beam-local-secret-2026",
        "--s3_region_name=eu-west-1",
        ],
        runner="DirectRunner")

    pipeline = beam.Pipeline(options=options)
    getweather = (
        pipeline
        # Lecture fichier csv sur bucket S3 --> PCollection
        | "Read File From RustFS" >> beam.io.ReadFromText(f"s3://beam-lake/{INPUT_FILE}",skip_header_lines=1)
        # Parsing de chaque ligne en city,latitude,longitude
        | "Parse cities" >> beam.Map(parse_city)
        # Redistribution
        | "Reshuffle" >> Reshuffle()
        # Appel API openmeteo pour récupérer la température pour chaque ville
        | "Get weather" >> beam.ParDo(GetWeather())
        # Structuration résultat vers csv
        | "Format CSV" >> beam.Map(format_csv)
        # Ecriture résultat fichier csv sur bucket S3
        | "Write results" >> beam.io.WriteToText(f"s3://beam-lake/{OUTPUT_FILE}",file_name_suffix=".csv",num_shards=1,header=("city,latitude,longitude,datetime,temperature,status"))
    )

    result = pipeline.run()
    result.wait_until_finish()
    metrics = result.metrics().query()

    for counter in metrics["counters"]:
        print(
            counter.key.metric.namespace,
            counter.key.metric.name,
            counter.committed
        )

    for distribution in metrics["distributions"]:
        print(
            distribution.key.metric.name,
            distribution.committed
        )        

# Main
if __name__ == "__main__":
    run()
