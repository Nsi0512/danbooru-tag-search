"""Remove value-bearing statistics from retained Parquet footer metadata.

The remote footer still contains statistics when downloaded. This sanitizer
limits retention; it is not a claim that those bytes were never received.
Parquet FileMetaData uses Thrift Compact Protocol, with ColumnMetaData field 12
holding Statistics. No column-data bytes are read by this module.
"""
from localdb import LocalError

def varint(value):
    out=bytearray()
    while value>127:out.append((value&127)|128);value>>=7
    out.append(value);return bytes(out)

class Reader:
    def __init__(self,data):self.data=data;self.pos=0
    def take(self,n):
        if n<0 or self.pos+n>len(self.data):raise LocalError('footer-invalid','構造メタデータが途中で切れています。')
        value=self.data[self.pos:self.pos+n];self.pos+=n;return value
    def number(self):
        value=0
        for shift in range(0,70,7):
            b=self.take(1)[0];value|=(b&127)<<shift
            if not b&128:return value
        raise LocalError('footer-invalid','メタデータ整数が範囲外です。')
    def value(self,kind,depth=0,field=False):
        if depth>64:raise LocalError('footer-invalid','メタデータの入れ子が深すぎます。')
        if kind in (1,2):return kind==1 if field else self.take(1)[0]==1
        if kind==3:return self.take(1)
        if kind in (4,5,6):return self.number()
        if kind==7:return self.take(8)
        if kind==8:return self.take(self.number())
        if kind in (9,10):
            header=self.take(1)[0];size=header>>4;item=header&15
            if size==15:size=self.number()
            if size>len(self.data):raise LocalError('footer-invalid','メタデータ配列が大きすぎます。')
            return item,[self.value(item,depth+1) for _ in range(size)]
        if kind==11:
            size=self.number()
            if not size:return 0,0,[]
            types=self.take(1)[0];key,val=types>>4,types&15
            return key,val,[(self.value(key,depth+1),self.value(val,depth+1)) for _ in range(size)]
        if kind==12:
            values=[];previous=0
            while True:
                header=self.take(1)[0]
                if not header:return values
                kind=header&15;delta=header>>4
                if delta:fid=previous+delta
                else:
                    encoded=self.number();fid=(encoded>>1)^-(encoded&1)
                values.append((fid,kind,self.value(kind,depth+1,field=True)));previous=fid
        raise LocalError('footer-invalid','未対応の構造メタデータ型です。')

def encode(kind,value,field=False):
    if kind in (1,2):return b'' if field else bytes([1 if value else 2])
    if kind in (3,7):return value
    if kind in (4,5,6):return varint(value)
    if kind==8:return varint(len(value))+value
    if kind in (9,10):
        item,values=value;size=len(values)
        header=bytes([(min(size,15)<<4)|item])+(varint(size) if size>=15 else b'')
        return header+b''.join(encode(item,v) for v in values)
    if kind==11:
        key,val,values=value
        return varint(len(values))+(bytes([(key<<4)|val])+b''.join(encode(key,k)+encode(val,v) for k,v in values) if values else b'')
    if kind==12:
        out=bytearray();previous=0
        for fid,t,v in value:
            delta=fid-previous
            out.extend(bytes([((delta if 0<delta<16 else 0)<<4)|t]))
            if not 0<delta<16:out.extend(varint((fid<<1)^(fid>>15)))
            out.extend(encode(t,v,field=True));previous=fid
        out.append(0);return bytes(out)
    raise LocalError('footer-invalid','未対応の構造メタデータ型です。')

def field_value(fields,identifier,kind):
    matches=[v for i,t,v in fields if i==identifier and t==kind]
    if len(matches)!=1:raise LocalError('footer-invalid','必須メタデータの構造が違います。')
    return matches[0]

def remove_statistics(data):
    reader=Reader(data);tree=reader.value(12)
    if reader.pos!=len(data):raise LocalError('footer-invalid','メタデータ末尾に余分な値があります。')
    groups=field_value(tree,4,9)
    if groups[0]!=12:raise LocalError('footer-invalid','行グループの型が違います。')
    removed=0
    for group in groups[1]:
        columns=field_value(group,1,9)
        if columns[0]!=12:raise LocalError('footer-invalid','列の型が違います。')
        for column in columns[1]:
            metadata=field_value(column,3,12)
            removed+=sum(fid==12 for fid,_,_ in metadata)
            metadata[:]=[(fid,t,v) for fid,t,v in metadata if fid!=12]
    return encode(12,tree),removed
