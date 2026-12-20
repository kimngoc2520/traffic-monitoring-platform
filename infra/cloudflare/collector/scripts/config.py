"""Compile the repository's canonical location configuration for the Worker."""
import json
from pathlib import Path
import yaml

root = Path(__file__).resolve().parents[4]
doc = yaml.safe_load((root / 'configs/locations.yaml').read_text(encoding='utf-8-sig'))
locations = doc['locations']
assert len(locations) == 4 and len({x['location_id'] for x in locations}) == 4
for loc in locations:
    assert -90 <= loc['latitude'] <= 90 and -180 <= loc['longitude'] <= 180
    assert loc['location_id'].replace('-', '').isalnum()
(root / 'infra/cloudflare/collector/src/generated-locations.json').write_text(json.dumps(doc), encoding='utf-8')
