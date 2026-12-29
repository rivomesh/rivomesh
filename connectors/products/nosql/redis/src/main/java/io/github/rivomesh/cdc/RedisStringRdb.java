package io.github.rivomesh.cdc;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Bounded Redis 7.4 string or hashtable RDB baseline. Unknown opcodes never imply a partial snapshot. */
final class RedisStringRdb {
    record Row(int database,byte[] key,byte[] value,Long expiresAt){}
    private final DataInputStream in;
    private int remaining=4194304;
    private RedisStringRdb(byte[] bytes){
        in=new DataInputStream(new ByteArrayInputStream(bytes));
    }
    private static IOException invalid(){return new IOException("REDIS_RDB_INVALID_OR_UNSUPPORTED");}

    static List<Row> read(byte[] bytes)throws IOException{
        return read(bytes,false);
    }
    static List<Row> read(byte[] bytes,boolean hashes)throws IOException{
        if(bytes.length<18||bytes.length>8388608)throw invalid();
        long crc=0;
        for(int i=0;i<bytes.length-8;i++){
            crc^=bytes[i]&255;
            for(int bit=0;bit<8;bit++)crc=(crc>>>1)^((crc&1)==0?0:0x95ac9329ac4bc9b5L);
        }
        return new RedisStringRdb(bytes).rows(crc,hashes);
    }
    private List<Row> rows(long checksum,boolean hashes)throws IOException{
        var result=new ArrayList<Row>();
        if(!new String(in.readNBytes(9),StandardCharsets.US_ASCII).equals("REDIS0012"))throw invalid();
        int db=-1;
        Long expiry=null;
        while(true){
            int type=in.readUnsignedByte();
            switch(type){
                case 250 -> {string();string();} // AUX
                case 254 -> db=length();
                case 251 -> {length();length();} // resize hints
                case 252 -> {
                    if(expiry!=null)throw invalid();
                    expiry=Long.reverseBytes(in.readLong());
                    if(expiry<0)throw invalid();
                }
                case 248 -> length(); // idle time
                case 249 -> in.readUnsignedByte(); // LFU
                case 0,4 -> {
                    if((type==4)!=hashes||db<0||result.size()>=10000)throw invalid();
                    byte[] key=string(),value=hashes?hash():string();
                    if(key.length+value.length>1048576)throw invalid();
                    result.add(new Row(db,key,value,expiry));
                    expiry=null;
                }
                case 255 -> {
                    if(expiry!=null||Long.reverseBytes(in.readLong())!=checksum||in.read()!=-1)throw invalid();
                    return List.copyOf(result);
                }
                default -> throw invalid();
            }
        }
    }
    // Base64 contains no JSON quote or escape characters. Sort for stable restart images.
    private byte[] hash()throws IOException{
        int count=length();
        if(count<1||count>10000)throw invalid();
        var fields=new TreeMap<String,String>();
        var encoder=Base64.getEncoder();
        for(int i=0;i<count;i++){
            if(fields.put(encoder.encodeToString(string()),encoder.encodeToString(string()))!=null)throw invalid();
        }
        var json=new StringJoiner(",","{","}");
        fields.forEach((k,v)->json.add('"'+k+"\":\""+v+'"'));
        return json.toString().getBytes(StandardCharsets.US_ASCII);
    }
    private int length()throws IOException{return length(in.readUnsignedByte());}
    private int length(int b)throws IOException{
        if(b<64)return b;
        if(b<128)return ((b&63)<<8)|in.readUnsignedByte();
        if(b!=128&&b!=129)throw invalid();
        long n=b==128?Integer.toUnsignedLong(in.readInt()):in.readLong();
        if(n<0||n>Integer.MAX_VALUE)throw invalid();
        return (int)n;
    }
    private byte[] string()throws IOException{
        int b=in.readUnsignedByte();
        byte[] out;
        if(b<192){
            int n=length(b);
            if(n>remaining)throw invalid();
            out=new byte[n];
            in.readFully(out);
        }else if(b==195){
            int compressed=length(),size=length();
            if(compressed>in.available()||size>remaining)throw invalid();
            out=expand(in.readNBytes(compressed),size);
        }else{
            int number=switch(b){
                case 192 -> in.readByte();
                case 193 -> Short.reverseBytes(in.readShort());
                case 194 -> Integer.reverseBytes(in.readInt());
                default -> throw invalid();
            };
            out=Integer.toString(number).getBytes(StandardCharsets.US_ASCII);
        }
        remaining-=out.length;
        if(remaining<0)throw invalid();
        return out;
    }
    private static byte[] expand(byte[] compressed,int size)throws IOException{
        byte[] out=new byte[size];
        var input=new DataInputStream(new ByteArrayInputStream(compressed));
        int pos=0;
        while(input.available()>0){
            int token=input.readUnsignedByte();
            if(token<32){
                int count=token+1;
                if(count>size-pos)throw invalid();
                input.readFully(out,pos,count);
                pos+=count;
            }else{
                int count=token>>>5;
                if(count==7)count+=input.readUnsignedByte();
                count+=2;
                int from=pos-1-((token&31)<<8)-input.readUnsignedByte();
                if(from<0||count>size-pos)throw invalid();
                while(count-->0)out[pos++]=out[from++];
            }
        }
        if(pos!=size)throw invalid();
        return out;
    }
}
