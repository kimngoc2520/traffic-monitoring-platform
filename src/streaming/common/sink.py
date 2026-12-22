"""Writes to MinIO (s3a://bucket) or a local folder through Hadoop FileSystem."""
import json


class Sink:
    def __init__(self, spark, root: str):
        self.spark, self.root = spark, root.rstrip("/")

    def path(self, rel: str) -> str:
        return f"{self.root}/{rel}"

    def _fs(self, rel):
        p = self.spark._jvm.org.apache.hadoop.fs.Path(self.path(rel))
        return p.getFileSystem(self.spark._jsc.hadoopConfiguration()), p

    def parquet(self, df, rel):
        df.write.mode("overwrite").parquet(self.path(rel))

    def put_stream(self, rel, chunks) -> int:
        """Copy an iterator of bytes to `rel` chunk by chunk (driver memory = one chunk)."""
        fs, p = self._fs(rel)
        total = 0
        out = fs.create(p, True)
        try:
            for chunk in chunks:
                out.write(bytearray(chunk))
                total += len(chunk)
        finally:
            out.close()
        return total

    def write_json(self, rel, obj):
        fs, p = self._fs(rel)
        out = fs.create(p, True)
        try:
            out.write(bytearray(json.dumps(obj, indent=2, default=str).encode("utf-8")))
        finally:
            out.close()

    def read_json(self, rel):
        fs, p = self._fs(rel)
        if not fs.exists(p):
            return None
        stream = fs.open(p)
        try:
            return json.loads(self.spark._jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8"))
        finally:
            stream.close()

    def exists(self, rel) -> bool:
        fs, p = self._fs(rel)
        return bool(fs.exists(p))

    def list_names(self, rel):
        fs, p = self._fs(rel)
        if not fs.exists(p):
            return []
        return sorted(s.getPath().getName() for s in fs.listStatus(p))

    def mkdirs(self, rel):
        fs, p = self._fs(rel)
        fs.mkdirs(p)

    def delete(self, rel, recursive=False):
        fs, p = self._fs(rel)
        fs.delete(p, recursive)

    def rename(self, src, dst):
        fs, s = self._fs(src)
        _, d = self._fs(dst)
        if not fs.rename(s, d):
            raise OSError(f"rename failed: {src} -> {dst}")

    def publish(self, staging, final, backup, marker, new_marker):
        """Replace `final` by `staging` without ever losing the last good output.
        Object stores have no atomic directory rename, so this is a short, reversible
        swap: marker removed (readers see 'not ready') -> old copy parked in `backup`
        -> staging moved in -> marker written. Any failure restores the old copy."""
        old_marker = self.read_json(marker)
        self.mkdirs(final.rsplit("/", 1)[0])
        self.delete(marker)
        parked = published = False  # what has actually been done so far
        try:
            self.delete(backup, True)
            if self.exists(final):
                self.mkdirs(backup.rsplit("/", 1)[0])
                self.rename(final, backup)
                parked = True
            self.rename(staging, final)
            published = True
            self.write_json(marker, new_marker)
        except Exception:
            # Undo only what happened: never delete `final` unless it is the new copy.
            if published:
                self.delete(final, True)
            if parked:
                self.rename(backup, final)
            if old_marker and self.exists(final):
                self.write_json(marker, old_marker)
            raise
