import os
import sys
from pathlib import Path
from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv()

_venv_python = Path(__file__).resolve().parent.parent / ".venv" / "Scripts" / "python.exe"
PYTHON_EXEC = str(_venv_python) if _venv_python.exists() else sys.executable

os.environ["PYSPARK_PYTHON"] = PYTHON_EXEC
os.environ["PYSPARK_DRIVER_PYTHON"] = PYTHON_EXEC

# Cấu hình Cloudflare R2 (dùng chung cho Bronze & Silver, hỗ trợ tách bucket nếu cần)
R2_ENDPOINT_URL = os.environ["R2_ENDPOINT_URL"]
R2_ACCESS_KEY_ID = os.environ["R2_ACCESS_KEY_ID"]
R2_SECRET_ACCESS_KEY = os.environ["R2_SECRET_ACCESS_KEY"]

R2_BUCKET_NAME = os.getenv("R2_BUCKET_NAME", "sample-traffic")
R2_BRONZE_BUCKET = os.getenv("R2_BRONZE_BUCKET", R2_BUCKET_NAME)
R2_SILVER_BUCKET = os.getenv("R2_SILVER_BUCKET", R2_BUCKET_NAME)

# Cấu hình YOLO11m
YOLO_MODEL_PATH = os.getenv("YOLO_MODEL_PATH", "yolo11m.pt")
YOLO_IMGSZ = int(os.getenv("YOLO_IMGSZ", "960"))
YOLO_CONF = float(os.getenv("YOLO_CONF", "0.20"))
VEHICLE_CLASSES = {2: "car", 3: "motorcycle", 5: "bus", 7: "truck"}

def create_spark_session(app_name: str = "Traffic-Silver-Camera") -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4")
        .config("spark.hadoop.fs.s3a.endpoint", R2_ENDPOINT_URL)
        .config("spark.hadoop.fs.s3a.access.key", R2_ACCESS_KEY_ID)
        .config("spark.hadoop.fs.s3a.secret.key", R2_SECRET_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "true")
        .config("spark.hadoop.fs.s3a.multiobjectdelete.enable", "false")
        .config("spark.hadoop.fs.s3a.change.detection.mode", "none")
        .config("spark.hadoop.fs.s3a.change.detection.version.required", "false")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark