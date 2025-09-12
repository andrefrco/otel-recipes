#!/usr/bin/env python3
import json
import requests
import time

def send_trace():
    # Lê o trace de teste
    with open('test_trace.json', 'r') as f:
        trace_data = json.load(f)
    
    # Envia para o collector
    url = "http://localhost:4318/v1/traces"
    headers = {"Content-Type": "application/json"}
    
    try:
        response = requests.post(url, json=trace_data, headers=headers)
        print(f"Status: {response.status_code}")
        print(f"Response: {response.text}")
    except Exception as e:
        print(f"Erro: {e}")

if __name__ == "__main__":
    print("Aguardando collector inicializar...")
    time.sleep(3)
    print("Enviando trace de teste...")
    send_trace()
