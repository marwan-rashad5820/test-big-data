"""
Structured logging configuration for Spark jobs with file rotation.
"""
import logging
import sys
from pathlib import Path
from datetime import datetime
from logging.handlers import RotatingFileHandler
from typing import Optional


class SparkJobLogger:
    """Custom logger for Spark jobs with metrics tracking."""
    
    def __init__(
        self,
        job_name: str,
        log_dir: str = "logs",
        level: int = logging.INFO
    ):
        self.job_name = job_name
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.metrics = {}
        
        self.logger = logging.getLogger(job_name)
        self.logger.setLevel(level)
        self.logger.handlers = []
        
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        log_file = self.log_dir / f"{job_name}_{timestamp}.log"
        file_handler = RotatingFileHandler(
            log_file,
            maxBytes=10*1024*1024,
            backupCount=5
        )
        file_handler.setLevel(level)
        
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(level)
        
        formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S"
        )
        file_handler.setFormatter(formatter)
        console_handler.setFormatter(formatter)
        
        self.logger.addHandler(file_handler)
        self.logger.addHandler(console_handler)
    
    def info(self, msg: str) -> None:
        self.logger.info(msg)
    
    def warning(self, msg: str) -> None:
        self.logger.warning(msg)
    
    def error(self, msg: str) -> None:
        self.logger.error(msg)
    
    def debug(self, msg: str) -> None:
        self.logger.debug(msg)
    
    def track_metric(self, name: str, value: any) -> None:
        """Track a metric for this job."""
        self.metrics[name] = value
        self.logger.info(f"METRIC: {name} = {value}")
    
    def log_summary(self) -> None:
        """Log all tracked metrics as a summary."""
        self.logger.info("=" * 50)
        self.logger.info(f"JOB SUMMARY: {self.job_name}")
        self.logger.info("=" * 50)
        for name, value in self.metrics.items():
            self.logger.info(f"  {name}: {value}")
        self.logger.info("=" * 50)


def setup_logger(
    job_name: str,
    log_dir: str = "logs",
    level: int = logging.INFO
) -> SparkJobLogger:
    """
    Configure structured logging with file rotation and console output.
    
    Args:
        job_name: Name of the Spark job
        log_dir: Directory for log files
        level: Logging level
    
    Returns:
        SparkJobLogger instance with metrics tracking
    """
    return SparkJobLogger(job_name, log_dir, level)
