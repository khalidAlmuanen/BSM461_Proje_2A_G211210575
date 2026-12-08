# -*- coding: utf-8 -*-
"""Z8 s3 deneyi oncesi: yarim kalmis cikti klasorunu siler (yalnizca satis_ciro cikti yolu)."""
import sys
from pyspark.sql import SparkSession

yol = sys.argv[1] if len(sys.argv) > 1 else "s3a://islenmis/akis/satis_ciro/"
spark = SparkSession.builder.appName("z8-s3-temizle").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
jvm = spark._jvm
conf = spark._jsc.hadoopConfiguration()
p = jvm.org.apache.hadoop.fs.Path(yol)
fs = p.getFileSystem(conf)
if fs.exists(p):
    print("[s3temizle] siliniyor:", yol, "->", fs.delete(p, True))
else:
    print("[s3temizle] yol yok:", yol)
spark.stop()
