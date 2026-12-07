#!/usr/bin/env python3
"""Repack official MoviePy 2.2.1 with a tested patched-Pillow dependency range.

No MoviePy implementation files are changed. The local version and regenerated
RECORD identify the metadata-only compatibility build.
"""
import base64
import csv
import hashlib
import io
from pathlib import Path
import urllib.request
import zipfile

URL='https://files.pythonhosted.org/packages/9a/73/7d3b2010baa0b5eb1e4dfa9e4385e89b6716be76f2fa21a6c0fe34b68e5a/moviepy-2.2.1-py3-none-any.whl'
SHA256='6b56803fec2ac54b557404126ac1160e65448e03798fa282bd23e8fab3795060'
VERSION='2.2.1+tater.1'


def build():
    data=urllib.request.urlopen(URL,timeout=30).read(1024*1024)
    if hashlib.sha256(data).hexdigest()!=SHA256:
        raise RuntimeError('Official MoviePy wheel checksum did not match.')
    files={}
    old='moviepy-2.2.1.dist-info/'
    new=f'moviepy-{VERSION}.dist-info/'
    with zipfile.ZipFile(io.BytesIO(data)) as wheel:
        for name in wheel.namelist():
            if name.endswith('/RECORD'): continue
            value=wheel.read(name)
            target=name.replace(old,new)
            if name==old+'METADATA':
                text=value.decode()
                assert 'Requires-Dist: pillow<12.0,>=9.2.0' in text
                text=text.replace('Version: 2.2.1\n',f'Version: {VERSION}\n',1)
                text=text.replace('Requires-Dist: pillow<12.0,>=9.2.0','Requires-Dist: pillow<14,>=13.0.0',1)
                value=text.encode()
            files[target]=value
    records=io.StringIO()
    writer=csv.writer(records,lineterminator='\n')
    for name,value in sorted(files.items()):
        digest=base64.urlsafe_b64encode(hashlib.sha256(value).digest()).decode().rstrip('=')
        writer.writerow([name,'sha256='+digest,len(value)])
    writer.writerow([new+'RECORD','',''])
    files[new+'RECORD']=records.getvalue().encode()
    target=Path(__file__).resolve().parents[1]/f'vendor/wheels/common/moviepy-{VERSION}-py3-none-any.whl'
    target.parent.mkdir(parents=True,exist_ok=True)
    with zipfile.ZipFile(target,'w',compression=zipfile.ZIP_DEFLATED) as wheel:
        for name,value in sorted(files.items()):
            entry=zipfile.ZipInfo(name,date_time=(2026,1,1,0,0,0))
            entry.compress_type=zipfile.ZIP_DEFLATED
            wheel.writestr(entry,value)
    print(target.name,hashlib.sha256(target.read_bytes()).hexdigest())


if __name__=='__main__': build()
