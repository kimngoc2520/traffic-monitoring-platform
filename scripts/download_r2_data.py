"""Export R2 traffic data; optionally select complete collection cycles."""
import argparse
import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

PREFIXES = ('tomtom/', 'camera/', 'weather/', 'manifests/')
LOCATIONS = {'loc-01', 'loc-02', 'loc-03', 'loc-04'}
EXPECTED = {(p.rstrip('/'), loc) for p in PREFIXES[:3] for loc in LOCATIONS}


def timestamp(data):
    return datetime.fromisoformat(data['scheduled_ts'].replace('Z', '+00:00')).astimezone(timezone.utc)


def select_samples(objects, read_json, n):
    """Match actual metadata timestamps and raw keys, never truncate by file count."""
    keys = set(objects)
    manifests = {}
    for key in keys:
        if key.startswith('manifests/') and key.endswith('.json'):
            data = read_json(key)
            manifests[timestamp(data)] = key
    groups = {}
    for key in keys:
        if not key.startswith(PREFIXES[:3]) or not key.endswith('.meta.json'):
            continue
        data = read_json(key)
        source = key.split('/')[0]
        loc = data.get('location_id')
        if (source, loc) not in EXPECTED:
            continue
        stem = key.removesuffix('.meta.json')
        candidates = [stem, stem + ('.jpg' if source == 'camera' else '.json')]
        uri = data.get('raw_uri')
        if isinstance(uri, str):
            candidates.extend(k for k in (uri, uri.split('/', 3)[-1]) if k in keys)
        raw = next((k for k in candidates if k in keys and k.startswith(source + '/')), None)
        if raw is None or objects[raw]['Size'] == 0:
            continue
        slot = timestamp(data)
        groups.setdefault(slot, {}).setdefault((source, loc), []).append((raw, key))
    selected = []
    count = 0
    for slot in sorted(manifests, reverse=True):
        group = groups.get(slot, {})
        if set(group) != EXPECTED or any(len(v) != 1 for v in group.values()):
            continue
        selected.append(manifests[slot])
        for pairs in group.values():
            selected.extend(pairs[0])
        count += 1
        if count == n:
            break
    return sorted(set(selected)), count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--samples', type=int, help='Number of latest complete cycles; omit for all data')
    args = parser.parse_args()
    if args.samples is not None and args.samples <= 0:
        parser.error('--samples must be greater than zero')
    import boto3
    from dotenv import load_dotenv
    root = Path(__file__).resolve().parent.parent
    load_dotenv(root / '.env')
    s3 = boto3.client('s3', endpoint_url=os.environ['R2_ENDPOINT_URL'],
                      aws_access_key_id=os.environ['R2_ACCESS_KEY_ID'],
                      aws_secret_access_key=os.environ['R2_SECRET_ACCESS_KEY'], region_name='auto')
    bucket = os.environ['R2_BUCKET_NAME']
    objects = {}
    paginator = s3.get_paginator('list_objects_v2')
    for prefix in PREFIXES:
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get('Contents', []):
                if not obj['Key'].endswith('/'):
                    objects[obj['Key']] = obj
    def read_json(key):
        body = s3.get_object(Bucket=bucket, Key=key)['Body']
        try:
            return json.loads(body.read())
        finally:
            body.close()
    if args.samples is None:
        selected = sorted(objects)
        label = 'full-data'
    else:
        selected, count = select_samples(objects, read_json, args.samples)
        print(f'Complete cycles found: {count}/{args.samples}')
        if count < args.samples:
            print('WARNING: fewer complete cycles available than requested.')
        label = f'samples-{count}'
    if not selected:
        raise SystemExit('No matching data. Check object keys, metadata and manifest schema.')
    output = Path.home() / ('traffic-' + label + '-' + datetime.now().strftime('%Y%m%d-%H%M%S-%f'))
    output.mkdir()
    total_bytes = 0
    for key in selected:
        destination = (output / key).resolve()
        if not destination.is_relative_to(output.resolve()):
            raise ValueError(f'Unsafe object key: {key}')
        destination.parent.mkdir(parents=True, exist_ok=True)
        s3.download_file(bucket, key, str(destination))
        total_bytes += objects[key]['Size']
        print('Downloaded:', key)
    for filename in ('configs/locations.yaml', 'docs/architecture/data_contract.md', 'infra/cloudflare/collector/wrangler.toml'):
        source = root / filename
        if source.is_file():
            destination = output / filename
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, destination)
        else:
            print('Configuration not found:', filename)
    archive = shutil.make_archive(str(output), 'zip', output)
    print(f'\nTotal R2 files: {len(selected)}')
    print(f'Total data size: {total_bytes / 1024 / 1024:.2f} MiB')
    print('ZIP file:', archive)


if __name__ == '__main__':
    main()
