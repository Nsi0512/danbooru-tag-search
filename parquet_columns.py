"""Pinned snapshot metadata inspection and explicit column-only acquisition.

inspect downloads only the footer metadata, not column values. Data acquisition is
separate and requires an externally approved plan; this module never falls back
to downloading a whole file when HTTP Range is unsupported.
"""
from __future__ import annotations
import argparse
import hashlib
import io
import json
from pathlib import Path
import re
import struct
import sys
import urllib.request
from localdb import LocalError,atomic_json,canonical,digest
from parquet_footer import remove_statistics

REPOSITORY='Shio-Koube/Danbooru-2026-parquet-metadata'
REVISION='203df76a018bd5d463c37666c394b88b5acaa202'
COLUMNS=('id','tag_string','updated_at','is_deleted','is_pending','is_banned')
SIZES=(496771435,534679045,591608892,636837865,648045634,652247167,673454665,678362123,676711652,656964866)

def arrow():
    try:import pyarrow.parquet as pq
    except ImportError as e:raise LocalError('dependency-missing','投稿取込みの任意依存pyarrow==22.0.0が必要です。') from e
    return pq

class RangeReader:
    def __init__(self,url,size,*,opener=None):
        self.url=url;self.size=size;self.transferred=0;self.requests=0;self.opener=opener or urllib.request.urlopen
    def read(self,start,length):
        if start<0 or length<1 or start+length>self.size:
            raise LocalError('range-invalid','ファイル範囲外です。')
        req=urllib.request.Request(self.url,headers={'Range':f'bytes={start}-{start+length-1}','Accept-Encoding':'identity','User-Agent':'danbooru-tag-search/2.0'})
        with self.opener(req,timeout=45) as response:
            # No read occurs if a server ignores Range. Do not accidentally download 6GB.
            content_range=response.headers.get('Content-Range','')
            if response.status!=206 or content_range!=f'bytes {start}-{start+length-1}/{self.size}':
                raise LocalError('range-unsupported','正確なHTTP Range応答がありません。原本取得へ切り替えません。')
            data=response.read(length+1)
            self.transferred+=len(data);self.requests+=1
            if len(data)!=length:raise LocalError('range-truncated','範囲取得の長さが不一致です。')
            return data

def inspect_file(index):
    if type(index) is not int or not 0<=index<len(SIZES):raise LocalError('invalid-input','ファイル番号が不正です。')
    name=f'output_part_{index:02d}.parquet'
    url=f'https://huggingface.co/datasets/{REPOSITORY}/resolve/{REVISION}/{name}'
    reader=RangeReader(url,SIZES[index])
    tail=reader.read(reader.size-8,8)
    if tail[4:]!=b'PAR1':raise LocalError('parquet-invalid','Parquetマジックが不一致です。')
    footer_length=struct.unpack('<I',tail[:4])[0]
    if not 0<footer_length<=8*1024*1024:raise LocalError('footer-limit','メタデータが上限を超えます。')
    footer=reader.read(reader.size-8-footer_length,footer_length)
    metadata=arrow().read_metadata(io.BytesIO(b'PAR1'+footer+tail))
    original_footer_hash=hashlib.sha256(footer).hexdigest()
    schema=set(metadata.schema.names)
    if not set(COLUMNS)<=schema:raise LocalError('columns-missing','必要な列がありません。')
    groups=[]
    for g in range(metadata.num_row_groups):
        group=metadata.row_group(g);chunks=[]
        for i in range(group.num_columns):
            col=group.column(i)
            if col.path_in_schema not in COLUMNS:continue
            offsets=[x for x in [col.dictionary_page_offset,col.data_page_offset] if x is not None and x>=4]
            start=min(offsets)
            if start+col.total_compressed_size>reader.size-8-footer_length:raise LocalError('parquet-invalid','列領域とメタデータが重なります。')
            chunks.append({'column':col.path_in_schema,'start':start,'bytes':col.total_compressed_size})
        if {c['column'] for c in chunks}!=set(COLUMNS):raise LocalError('columns-missing','行グループの列が不足しています。')
        groups.append({'index':g,'rows':group.num_rows,'chunks':chunks,'bytes':sum(x['bytes'] for x in chunks)})
    footer,removed=remove_statistics(footer)
    tail=struct.pack('<I',len(footer))+b'PAR1'
    return {'name':name,'url':url,'originalBytes':reader.size,'footerStart':reader.size-8-footer_length,
        'footerHex':footer.hex(),'tailHex':tail.hex(),'footerSha256':hashlib.sha256(footer).hexdigest(),
        'originalFooterSha256':original_footer_hash,'statisticsRemoved':removed,'footerStatisticsRetained':False,
        'rows':metadata.num_rows,'groups':groups,'columnBytes':sum(x['bytes'] for x in groups),
        'metadataTransferredBytes':reader.transferred,'metadataRequests':reader.requests}

def inspect_all(out,*,structural_metadata_approved=False):
    if not structural_metadata_approved:
        raise LocalError('metadata-approval-required','列位置の確認用メタデータには不要列の統計も含まれます。受信範囲の本人確認が必要です。')
    files=[]
    for i in range(len(SIZES)):
        f=inspect_file(i);files.append(f)
        print(canonical({'file':f['name'],'rows':f['rows'],'columnBytes':f['columnBytes'],'metadataTransferredBytes':f['metadataTransferredBytes']}),flush=True)
    plan={'formatVersion':1,'repository':REPOSITORY,'revision':REVISION,'columns':list(COLUMNS),'files':files,
        'originalBytes':sum(SIZES),'estimatedColumnBytes':sum(f['columnBytes'] for f in files),
        'metadataTransferredBytes':sum(f['metadataTransferredBytes'] for f in files),
        'acquisitionApproved':False,'globalBoundary':None,'globalBoundaryReason':'not-established',
        'structuralMetadataScope':'full footer received, value statistics removed before retention; requires explicit exception'}
    atomic_json(out,plan);return plan

def validate_plan(plan):
    if plan.get('revision')!=REVISION or plan.get('repository')!=REPOSITORY or plan.get('columns')!=list(COLUMNS):
        raise LocalError('plan-mismatch','取得計画のrevisionまたは必要列が違います。')
    if len(plan.get('files',[]))!=len(SIZES):raise LocalError('plan-mismatch','ファイル一覧が不一致です。')
    for i,f in enumerate(plan['files']):
        expected=f'https://huggingface.co/datasets/{REPOSITORY}/resolve/{REVISION}/output_part_{i:02d}.parquet'
        if f.get('url')!=expected or f.get('originalBytes')!=SIZES[i]:raise LocalError('plan-mismatch','取得先が固定した配布物と一致しません。')
        if hashlib.sha256(bytes.fromhex(f['footerHex'])).hexdigest()!=f['footerSha256']:
            raise LocalError('plan-mismatch','footerのhashが不一致です。')

def acquire_group(plan,file_index,group_index,outdir,*,discard_incomplete=False):
    """Explicit call after approval. Returns a minimal selected-column Parquet file.

    A sparse temporary file contains footer and selected column chunks only;
    unrequested byte ranges are never read from the server.

    discard_incomplete: 呼出し元が「照合できる receipt がない未完了の残骸」と
    確認したグループにだけ真を渡す。残骸を消して取り直す。既定は従来どおり
    output-exists で止める（既存の成果物を無条件に消さない）。
    """
    validate_plan(plan)
    f=plan['files'][file_index];g=f['groups'][group_index]
    root=Path(outdir);root.mkdir(parents=True,exist_ok=True)
    sparse=root/(f['name']+f'.group-{group_index}.sparse')
    selected=root/(f['name']+f'.group-{group_index}.selected.parquet')
    receipt=Path(str(selected)+'.receipt.json')
    if selected.exists() or sparse.exists():
        if not discard_incomplete:raise LocalError('output-exists','既存の取得結果を上書きしません。')
        for stale in (receipt,selected,sparse):
            try:stale.unlink()
            except FileNotFoundError:pass
            except OSError as e:
                raise LocalError('output-busy','未完了の取得結果を片付けられません。取得中の処理がないことを確認し、'+str(stale)+' を手で削除してから再実行してください。') from e
    reader=RangeReader(f['url'],f['originalBytes'])
    try:
        # Only requested chunks plus metadata are populated; no unrelated fields are fetched.
        with sparse.open('wb') as output:
            output.write(b'PAR1')
            output.seek(f['footerStart']);output.write(bytes.fromhex(f['footerHex'])+bytes.fromhex(f['tailHex']))
            for chunk in g['chunks']:
                if chunk['column'] not in COLUMNS:raise LocalError('unexpected-column','未許可の列です。')
                output.seek(chunk['start'])
                for offset in range(0,chunk['bytes'],8*1024*1024):
                    output.write(reader.read(chunk['start']+offset,min(8*1024*1024,chunk['bytes']-offset)))
        pq=arrow()
        parquet=pq.ParquetFile(sparse,pre_buffer=False)
        writer=None
        try:
            for batch in parquet.iter_batches(batch_size=10000,row_groups=[group_index],columns=list(COLUMNS),use_threads=False):
                if set(batch.schema.names)!=set(COLUMNS):raise LocalError('unexpected-column','出力列が不一致です。')
                if writer is None:writer=pq.ParquetWriter(selected,batch.schema,compression='zstd')
                writer.write_batch(batch)
        finally:
            if writer:writer.close()
            parquet.close()
    except BaseException:
        # receipt のない .sparse / .selected は検証できない残骸なので残さない。
        # 次回は未完了として作り直せる（半端な .sparse が再開を妨げない）。
        for partial in (receipt,selected,sparse):
            try:partial.unlink()
            except OSError:pass
        raise
    sparse.unlink()
    receipt_doc={'file':f['name'],'group':group_index,'rows':g['rows'],'transferredBytes':reader.transferred,
        'requests':reader.requests,'columns':list(COLUMNS),'selectedBytes':selected.stat().st_size,
        'originalColumnsDownloaded':False,'revision':REVISION,'globalBoundary':None,'selectedSha256':digest(selected)}
    atomic_json(str(selected)+'.receipt.json',receipt_doc)
    return selected,receipt_doc

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--inspect',action='store_true');p.add_argument('--out',required=True)
    p.add_argument('--structural-metadata-approved',action='store_true',help='統計を含む構造メタデータの受信について本人確認済みの場合だけ指定')
    args=p.parse_args(argv)
    if not args.inspect:p.error('取得は承認後の呼出し元から行います。このCLIは--inspectのみです。')
    try:
        plan=inspect_all(args.out,structural_metadata_approved=args.structural_metadata_approved)
        print(canonical({k:plan[k] for k in ['estimatedColumnBytes','metadataTransferredBytes','acquisitionApproved']}));return 0
    except (LocalError,OSError,ValueError) as e:
        print(canonical({'ok':False,'code':getattr(e,'code','inspect-failed'),'message':str(e)}),file=sys.stderr);return 1

if __name__=='__main__':sys.exit(main())
