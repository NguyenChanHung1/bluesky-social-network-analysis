"""Install the Delta and Kafka artifacts absent from the PySpark distribution."""
import hashlib
from pathlib import Path
from urllib.request import urlopen

import pyspark

jars = Path(pyspark.__file__).parent / "jars"
for line in Path(__file__).with_name("jars.sha256").read_text().splitlines():
    expected, path = line.split()
    with urlopen("https://repo.maven.apache.org/maven2/" + path, timeout=90) as response:
        data = response.read()
    if hashlib.sha256(data).hexdigest() != expected:
        raise ValueError(f"Checksum mismatch for {path}")
    (jars / Path(path).name).write_bytes(data)
