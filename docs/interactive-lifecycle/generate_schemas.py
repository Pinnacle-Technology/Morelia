import ast
import json
import sqlite3
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
tables = []
for path in sorted((ROOT / 'vue-dashboard/backend/app/models').glob('*.py')):
    tree = ast.parse(path.read_text(encoding='utf-8'))
    for cls in (n for n in tree.body if isinstance(n, ast.ClassDef)):
        table, fields, constraints = None, [], []
        for node in cls.body:
            if not isinstance(node, ast.Assign):
                continue
            name = getattr(node.targets[0], 'id', '')
            value = node.value
            if name == '__tablename__':
                table = ast.literal_eval(value)
            if name == '__table_args__':
                constraints = [ast.unparse(x).replace('db.', '') for x in value.elts]
            if not isinstance(value, ast.Call) or ast.unparse(value.func) != 'db.Column':
                continue
            kw = {k.arg: k.value for k in value.keywords}
            primary = ast.literal_eval(kw['primary_key']) if 'primary_key' in kw else False
            field = dict(name=name, type=ast.unparse(value.args[0]).replace('db.', ''),
                         nullable=ast.literal_eval(kw['nullable']) if 'nullable' in kw else not primary,
                         primaryKey=primary, unique=ast.literal_eval(kw['unique']) if 'unique' in kw else False)
            for arg in value.args:
                if isinstance(arg, ast.Call) and ast.unparse(arg.func) == 'db.ForeignKey':
                    field['references'] = ast.literal_eval(arg.args[0])
            for key in ['default', 'server_default', 'onupdate']:
                if key in kw:
                    field[key] = ast.unparse(kw[key])
            fields.append(field)
        if table:
            tables.append(dict(table=table, model=cls.name, fields=fields, constraints=constraints,
                               source=[path.relative_to(ROOT).as_posix(), cls.lineno], store='backend-db'))

for file, store in [('outbox.py', 'telemetry-db'), ('sink_delivery_outbox.py', 'delivery-db')]:
    path = ROOT / 'vue-dashboard/backend/app/watchdog_process' / file
    tree = ast.parse(path.read_text(encoding='utf-8'))
    schema = next(n for n in tree.body if isinstance(n, ast.Assign) and getattr(n.targets[0], 'id', '') == '_SCHEMA')
    connection = sqlite3.connect(':memory:')
    connection.executescript(ast.literal_eval(schema.value))
    for table, ddl in connection.execute("SELECT name, sql FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'").fetchall():
        unique = set()
        for index in connection.execute(f'PRAGMA index_list("{table}")').fetchall():
            if index[2]:
                columns = connection.execute(f'PRAGMA index_info("{index[1]}")').fetchall()
                if len(columns) == 1:
                    unique.add(columns[0][2])
        fields = []
        for _, name, type_, required, default, primary in connection.execute(f'PRAGMA table_info("{table}")'):
            field = dict(name=name, type=type_, nullable=not bool(required or (primary and type_ == 'INTEGER')),
                         primaryKey=bool(primary), unique=name in unique)
            if default is not None:
                field['server_default'] = default
            fields.append(field)
        tables.append(dict(table=table, model=table, fields=fields, constraints=[ddl],
                           source=[path.relative_to(ROOT).as_posix(), schema.lineno], store=store))
    connection.close()

tables.extend([
    dict(table='configured measurement', model='Influx sample point', store='influx-db',
         source=['vue-dashboard/backend/app/output/influx_sink.py', 629], constraints=[],
         fields=[dict(name=name, type=type_) for name, type_ in [
             ('measurement', 'Configured measurement name'), ('channel', 'String tag'),
             ('name', 'Device name tag'), ('value', 'Floating-point field'),
             ('timestamp', 'Integer timestamp in line protocol')]]),
    dict(table='configured measurement table', model='Quest sample row', store='quest-db',
         source=['vue-dashboard/backend/app/output/quest_sink.py', 128],
         constraints=['TIMESTAMP(timestamp) PARTITION BY DAY WAL', 'DEDUP UPSERT KEYS(timestamp, acquisition_id, sink_id, channel)'],
         fields=[dict(name=name, type=type_) for name, type_ in [
             ('timestamp', 'TIMESTAMP'), ('acquisition_id', 'SYMBOL'), ('sink_id', 'SYMBOL'),
             ('channel', 'SYMBOL'), ('name', 'SYMBOL'), ('value', 'DOUBLE')]])
])
target = Path(__file__).with_name('schemas.js')
target.write_text('window.lifecycleSchemas = ' + json.dumps(tables, indent=2) + ';\n', encoding='utf-8')
print(f'{len(tables)} storage models, {sum(len(t["fields"]) for t in tables)} fields: {target.name}')
