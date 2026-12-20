from pathlib import Path
import requests,hashlib
for sub,expected in [
    ('org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.10.0/iceberg-spark-runtime-4.0_2.13-1.10.0.jar','0480f1248e0a8b50ae2a730d7ad3e1a727351c362ca63f4a0c35182087a49323'),
    ('org/xerial/sqlite-jdbc/3.49.1.0/sqlite-jdbc-3.49.1.0.jar','5c8609d2ca341deb8c6f71778974b5ba4995c7d32d7c7c89d9392a3e72c39291')]:
    p=Path(sub.split('/')[-1])
    if not p.exists():
        r=requests.get('https://repo.maven.apache.org/maven2/'+sub,timeout=120)
        r.raise_for_status()
        assert hashlib.sha256(r.content).hexdigest()==expected
        p.write_bytes(r.content)
    assert hashlib.sha256(p.read_bytes()).hexdigest()==expected
    print(p,'OK')

