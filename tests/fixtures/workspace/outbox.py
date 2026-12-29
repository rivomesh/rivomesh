"""Only called with the disposable grid schema of the corresponding product fixture."""
import os
import subprocess
from pathlib import Path


def verify(jar, login, sql):
    sql("CREATE TABLE grid.orders(id BIGINT PRIMARY KEY,n BIGINT NOT NULL);"
        "CREATE TABLE grid.rm_cdc_head(table_name VARCHAR(64) PRIMARY KEY,epoch VARCHAR(64),last_seq BIGINT);"
        "CREATE TABLE grid.rm_cdc_orders(_rm_epoch VARCHAR(64),_rm_seq BIGINT,_rm_ordinal INT,"
        "_rm_side VARCHAR(2),_rm_count INT,id BIGINT,n BIGINT,PRIMARY KEY(_rm_epoch,_rm_seq,_rm_ordinal,_rm_side));"
        "INSERT INTO grid.orders VALUES(1,10);INSERT INTO grid.rm_cdc_head VALUES('orders','run',0)")
    subprocess.run(["java","-cp",jar,Path(__file__).with_name("OutboxProbe.java"),login["product"],
                    login["endpoint"],login["username"]],env=os.environ|{"OUTBOX_PASSWORD":login["credential"]},
                   check=True,timeout=65)
