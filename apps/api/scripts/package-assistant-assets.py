"""Package just the built native Assistant page and the chunks it references."""
from base64 import b64encode
from gzip import compress
from hashlib import sha256
from pathlib import Path
import json
import os
import sys
import re

os.umask(0o077)
here = Path(sys.argv[1]).resolve()
build = Path(__file__).resolve().parents[2] / 'web/.next'
pages = json.loads((build / 'app-build-manifest.json').read_text())['pages']
html = (build / 'server/app/case-assistant.html').read_bytes()
rsc = (build / 'server/app/case-assistant.rsc').read_bytes()
if sys.argv[2:] == ['--private-preview']:
    if b'data-workspace-mode="operator"' not in html or b'Checking your session' not in html:
        raise ValueError('A private operator preview build is required')
elif sys.argv[2:] or b'/case-assistant' not in html or b'data-assistant-surface="operator"' not in html or b'data-workspace-mode=' in html:
    raise ValueError('Expected the existing operator build')
assert b'NEXT_REDIRECT' not in html and b'redirect' not in rsc[:100]
paths = set(pages['/layout']) | set(pages['/case-assistant/page'])
paths.update(re.findall(r'/_next/(static/[a-zA-Z0-9_./-]+\.(?:js|css))', html.decode()))
files = {
    '/favicon.ico': ('image/x-icon', (build.parent / 'public/favicon.ico').read_bytes()),
    '/case-assistant.html': ('text/html; charset=utf-8', html),
    '/case-assistant.rsc': ('text/x-component; charset=utf-8', rsc),
}
for path in sorted(paths):
    assert re.fullmatch(r'static/[a-zA-Z0-9_./-]+\.(?:js|css)', path)
    file = build / path
    assert file.resolve().is_relative_to((build / 'static').resolve())
    content_type = 'text/css' if file.suffix == '.css' else 'text/javascript'
    files['/_next/' + path] = (content_type + '; charset=utf-8', file.read_bytes())

# Make the first render independent of separate Access decisions on browser
# subrequests. The exact built JS/CSS is served in the authenticated HTML.
def embed(match):
    attribute, path = match.groups()
    mime, body = files[path.decode()]
    return attribute + b'"data:' + mime.split(';')[0].encode() + b';base64,' + b64encode(body) + b'"'

pattern = rb'\b((?:src|href)=)"(/_next/static/[^"]+)"'
boot_html, embedded = re.subn(pattern, embed, html)
assert embedded >= 10 and not re.search(pattern, boot_html)
files['/case-assistant.html'] = ('text/html; charset=utf-8', boot_html)

assets = {name: {'type': mime, 'gzip': b64encode(compress(body, mtime=0)).decode()}
          for name, (mime, body) in files.items()}
checks = {name: {'sha256': sha256(body).hexdigest(), 'bytes': len(body)}
          for name, (_, body) in files.items()}
(here / 'assets.ts').write_text('export const assets: Readonly<Record<string, {type: string; gzip: string}>> = '
                                + json.dumps(assets, separators=(',', ':')) + ';\n')
(here / 'assets.private.json').write_text(json.dumps(checks, indent=2) + '\n')
print(f'Prepared {len(assets)} exact protected Assistant HTML, component and static files.')
