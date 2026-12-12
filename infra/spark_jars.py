"""Connector runtime dependencies missing from the Apache Spark 3.5.5 image."""
import hashlib
from pathlib import Path
from urllib.request import urlopen

packages = (
    ("org.apache.spark", "spark-sql-kafka-0-10_2.12", "3.5.5"),
    ("org.apache.spark", "spark-token-provider-kafka-0-10_2.12", "3.5.5"),
    ("org.apache.kafka", "kafka-clients", "3.4.1"),
    ("org.apache.commons", "commons-pool2", "2.11.1"),
)
destination = Path("/jars")
destination.mkdir()
for group, artifact, version in packages:
    filename = f"{artifact}-{version}.jar"
    url = f"https://repo.maven.apache.org/maven2/{group.replace('.', '/')}/{artifact}/{version}/{filename}"
    with urlopen(url, timeout=90) as response:
        content = response.read()
    with urlopen(url + ".sha1", timeout=30) as response:
        checksum = response.read().decode().strip()
    if hashlib.sha1(content).hexdigest() != checksum:
        raise RuntimeError(f"Invalid checksum: {filename}")
    (destination / filename).write_bytes(content)
