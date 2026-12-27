import json
import sys
from pathlib import Path

root = Path(sys.argv[1] if len(sys.argv)>1 else 'run')
template = Path(__file__).with_name('dashboard.html').read_text(encoding='utf-8')
data = json.dumps(json.loads((root/'results.json').read_text()),separators=(',',':')).replace('<','\\u003c')
(root/'finstream.html').write_text(template.replace('__DATA__',data),encoding='utf-8')
