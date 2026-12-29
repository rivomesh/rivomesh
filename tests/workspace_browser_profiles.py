CASES_UI = {
    "CLOUDBERRY": ("connection-workspace-greenplum-native.py","SELECT"),
    "GREENPLUM": ("connection-workspace-greenplum-native.py","SELECT"),
    "H2_DATABASE": ("h2_matrix.py","H2VERSION"),
    "CLICKHOUSE": ("editor_browser.py","toStartOfDay"),
    "GBASE_8C": ("compatible_matrix.py","COALESCE"),
    "KINGBASE": ("compatible_matrix.py","COALESCE"),
    "MYSQL": ("mysql.py","SELECT"),
    "POSTGRESQL": ("pg_grid_matrix.py","SELECT"),
    "OPENGAUSS": ("pg_grid_matrix.py","SELECT"),
    "TIDB": ("tidb.py","SELECT"),
    "OCEANBASE": ("oceanbase.py","SELECT"),
    "OSCAR": ("oscar_matrix.py","SELECT"),
    "PERCONA_SERVER": ("percona.py","SELECT"),
    "MARIADB": ("mariadb.py","SELECT"),
}

NATIVE_EXPORT = {
    'REDIS': 'native_export.py', 'REDIS_STREAMS': 'native_export.py',
    'KAFKA': 'kafka.py', 'PULSAR': 'pulsar.py',
}
CASES_UI.update({product:(script,None) for product,script in NATIVE_EXPORT.items()})


def browser_checks(product):
    if product in NATIVE_EXPORT:
        actions=['export']
        markers=['PASS exact native CSV download '+product]
        if product=='REDIS':
            actions.append('metrics')
            markers.append('PASS native instance statistics REDIS')
        return actions,markers
    return ['export','metrics'],['PASS '+name+' '+CASES_UI[product][1] for name in
        ('downloaded CSV and single-row statistics','tenant completion, insertion and live result')]
