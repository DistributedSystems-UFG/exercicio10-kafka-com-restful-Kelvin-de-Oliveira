from const import GRPC_HOST, REST_PORT
import requests

BASE = f'http://{GRPC_HOST}:{REST_PORT}'

print('=' * 45)
print(' Temperature Service — gRPC Client')
print('=' * 45)


print('\n[1] Latest reading:')
latest = requests.get(f'{BASE}/temperature/latest').json()
print(f"    {latest['timestamp']}  →  {latest['value']:.2f} °C")


print('\n[2] Last 5 readings:')
history = requests.get(f'{BASE}/temperature/history?limit=5').json()
if history['records']:
    for r in history['records']:
        print(f"    {r['timestamp']}  →  {r['value']:.2f} °C")
else:
    print('    (no data yet)')

print('\n[3] Overall average:')
avg = requests.get(f'{BASE}/temperature/average').json()
print(f"    {avg['average']:.2f} °C  over  {avg['count']} readings")