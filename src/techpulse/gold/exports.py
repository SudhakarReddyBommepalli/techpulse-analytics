"""Export one deterministic single CSV per Gold/audit dataset."""
from pathlib import Path
import os, csv

def export_csv(df, path):
    """Write a named CSV; use streaming local output on Windows and Spark elsewhere."""
    path=str(path); target=Path(path); target.parent.mkdir(parents=True,exist_ok=True)
    if os.name == "nt":
        # Hadoop's local writer requires winutils.exe on Windows. For this small
        # assignment-sized output, stream rows from Spark to a single local CSV.
        temp=target.with_name(target.name+".tmp")
        with temp.open("w",encoding="utf-8-sig",newline="") as handle:
            writer=csv.writer(handle,lineterminator="\n")
            writer.writerow(df.columns)
            for row in df.toLocalIterator(): writer.writerow(["" if value is None else value for value in row])
        os.replace(temp,target)
        return path
    temp=path+".__spark_tmp"
    jvm=df.sparkSession._jvm; hconf=df.sparkSession._jsc.hadoopConfiguration(); fs=jvm.org.apache.hadoop.fs.FileSystem.get(hconf)
    tmp=jvm.org.apache.hadoop.fs.Path(temp); dst=jvm.org.apache.hadoop.fs.Path(path)
    if fs.exists(tmp): fs.delete(tmp,True)
    if fs.exists(dst): fs.delete(dst,True)
    df.coalesce(1).write.mode("overwrite").option("header",True).option("nullValue","").csv(temp)
    parts=[f for f in fs.listStatus(tmp) if f.getPath().getName().startswith("part-")]
    if parts:
        fs.rename(parts[0].getPath(),dst)
    else:
        # Header-only output for empty DataFrames.
        headers=",".join(df.columns)+"\n"
        stream=fs.create(dst,True); stream.write(bytearray(headers.encode("utf-8"))); stream.close()
    fs.delete(tmp,True)
    return path

def export_all(datasets, output_dir):
    out={}
    for name,df in datasets.items(): out[name]=export_csv(df,Path(output_dir)/(name+".csv"))
    return out

