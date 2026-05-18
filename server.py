from kafka import KafkaConsumer
from const import BROKER_ADDR, BROKER_PORT, GRPC_PORT
import json
import sqlite3
import threading
import grpc
from concurrent import futures
import temperature_pb2
import temperature_pb2_grpc

DB_FILE = 'temperatures.db'

#database
def init_db():
    con = sqlite3.connect(DB_FILE)
    con.execute('''
        CREATE TABLE IF NOT EXISTS readings (
            id        INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT    NOT NULL,
            value     REAL    NOT NULL,
            average   REAL    NOT NULL
        )
    ''')
    con.commit()
    con.close()

def save_reading(record):
    con = sqlite3.connect(DB_FILE)
    con.execute(
        'INSERT INTO readings (timestamp, value, average) VALUES (?, ?, ?)',
        (record['timestamp'], record['value'], record['average'])
    )
    con.commit()
    con.close()

#thread que consome o kafka continuamente
def kafka_consumer_thread():
    consumer = KafkaConsumer(
        'topic_processed',
        bootstrap_servers=[BROKER_ADDR + ':' + BROKER_PORT],
        value_deserializer=lambda v: json.loads(v.decode()),
        auto_offset_reset='earliest'
    )

    print('Kafka consumer listening on topic_processed...')
    for msg in consumer:
        save_reading(msg.value)
        print(f'Saved to DB:  {msg.value}')

#endpoints REST
@app.route('/temperature/latest', methods=['GET'])
def get_latest():
    con = sqlite3.connect(DB_FILE)
    row = con.execute(
        'SELECT timestamp, value FROM readings ORDER BY id DESC LIMIT 1'
    ).fetchone()
    con.close()
    if row:
        return jsonify({'timestamp': row[0], 'value': row[1]})
    return jsonify({'timestamp': 'N/A', 'value': 0.0})

@app.route('/temperature/history', methods=['GET'])
def get_history():
    limit = request.args.get('limit', default=10, type=int)
    con = sqlite3.connect(DB_FILE)
    rows = con.execute(
        'SELECT timestamp, value FROM readings ORDER BY id DESC LIMIT ?',
        (limit,)
    ).fetchall()
    con.close()
    records = [{'timestamp': r[0], 'value': r[1]} for r in rows]
    return jsonify({'records': records})

@app.route('/temperature/average', methods=['GET'])
def get_average():
    con = sqlite3.connect(DB_FILE)
    row = con.execute(
        'SELECT AVG(average), COUNT(*) FROM readings'
    ).fetchone()
    con.close()
    return jsonify({
        'average': round(row[0] or 0, 2),
        'count':   row[1] or 0
    })

#main
init_db()
threading.Thread(target=kafka_thread, daemon=True).start()
print(f'REST server running on port {REST_PORT}')
app.run(host='0.0.0.0', port=int(REST_PORT))