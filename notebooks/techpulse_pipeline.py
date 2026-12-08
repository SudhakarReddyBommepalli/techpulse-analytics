# Databricks notebook source
# Python launcher intended to be imported/executed from a Databricks notebook.
# Upload this repository (Repos or workspace files) and source files to a UC Volume.
# Serverless compute may restrict packages/network; use its built-in Spark runtime.
import sys
sys.path.insert(0, "/Workspace/Users/<user>/techpulse-analytics/src")  # configure for your workspace checkout
from pyspark.sql import SparkSession
from techpulse.config import PipelineConfig
from techpulse.main import run_pipeline

spark = SparkSession.builder.getOrCreate()
config = PipelineConfig(
    input_dir="/Volumes/<catalog>/<schema>/<volume>/input",
    bronze_dir="/Volumes/<catalog>/<schema>/<volume>/processing/bronze",
    silver_dir="/Volumes/<catalog>/<schema>/<volume>/processing/silver",
    output_dir="/Volumes/<catalog>/<schema>/<volume>/output",
    model_dir="/Volumes/<catalog>/<schema>/<volume>/processing/gold",
    quality_dir="/Volumes/<catalog>/<schema>/<volume>/quality/reports",
    log_dir="/Volumes/<catalog>/<schema>/<volume>/quality/logs",
)
run_pipeline(spark, config)

