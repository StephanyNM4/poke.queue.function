import random
import azure.functions as func
import datetime
import json
import logging
import requests
import os
import pandas as pd
import io

from azure.storage.blob import BlobServiceClient
from dotenv import load_dotenv

app = func.FunctionApp()
load_dotenv()

# configurar el logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("uvicorn")

DOMAIN = os.getenv("DOMAIN")
AZURE_STORAGE_CONNECTION_STRING = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
BLOB_CONTAINER_NAME= os.getenv("BLOB_CONTAINER_NAME")
STORAGE_ACCOUNT_NAME = os.getenv("STORAGE_ACCOUNT_NAME")

@app.queue_trigger(arg_name="azqueue", 
                    queue_name="requests",
                    connection="QueueAzureWebJobsStorage"
) 

def QueueTriggerPokeReport(azqueue: func.QueueMessage):
    body = azqueue.get_body().decode('utf-8')
    record = json.loads(body)
    print(record)
    id = record[0]["id"]

    update_request( id , "inprogress" )
    print(f"id obtenido: {id}")
    request_info= get_request(id)

    pokemons = get_pokemons( request_info[0]["type"])
    print(request_info[0])
    sample_size = request_info[0].get("SampleSize", None)
    print(sample_size)

    if sample_size and (sample_size < len(pokemons)):
        print(f"Aplicando muestreo aleatorio de {sample_size} registros")
        pokemons = random.sample(pokemons, sample_size)
    
    pokemon_bytes = generate_csv_to_blob( pokemons )
    blob_name = f"poke_report_{id}.csv"
    upload_csv_to_blob( blob_name=blob_name, csv_data=pokemon_bytes )
    print( f"Archivo {blob_name} se subio con exito" )

    url_completa= f"https://{STORAGE_ACCOUNT_NAME}.blob.core.windows.net/{BLOB_CONTAINER_NAME}/{blob_name}"

    update_request( id , "completed", url_completa )


def update_request( id: int, status: str, url: str = None ) -> dict:
    payload = {
        "status": status
        , "id": id
    }
    if url:
        payload["url"] = url

    reponse = requests.put( f"{DOMAIN}/api/request" , json=payload )
    return reponse.json()

def get_pokemons( type: str ) -> dict:
    pokeapi_url = f"https://pokeapi.co/api/v2/type/{type}"
    response = requests.get(pokeapi_url, timeout=3000)
    data = response.json()
    pokemon_entries = data.get("pokemon", [] )
    return [ p["pokemon"] for p in pokemon_entries ]

def get_request(id: int) -> dict:
    reponse = requests.get( f"{DOMAIN}/api/request/{id}"  )
    return reponse.json()

def generate_csv_to_blob(pokemon_list: list) -> bytes:
    pokemons = []
    for p in pokemon_list:
        details = get_pokemon_details(p['url'])
        
        if details:
            pokemons.append({
                'name': p['name'],
                **details
            })
        else:
            pokemons.append({'name': p['name']})

    df = pd.DataFrame(pokemons)
    output = io.StringIO()
    df.to_csv(output, index=False, encoding='utf-8')
    csv_bytes = output.getvalue().encode('utf-8')
    output.close()
    return csv_bytes

def upload_csv_to_blob( blob_name: str, csv_data: bytes ):
    try:
        blob_service_client = BlobServiceClient.from_connection_string( AZURE_STORAGE_CONNECTION_STRING)
        blob_client = blob_service_client.get_blob_client( container = BLOB_CONTAINER_NAME, blob=blob_name )
        blob_client.upload_blob( csv_data , overwrite=True )
    except Exception as e:
        logger.error(f"Error al subir el archivo {e} ")
        raise

def get_pokemon_details(pokemon_url: str) -> dict:
    try:
        response = requests.get(pokemon_url, timeout=100)
        response.raise_for_status()
        data = response.json()

        stats = { stat['stat']['name']: stat['base_stat'] for stat in data.get('stats', []) }
        normalized_stats = {
            'HP': stats.get('hp', None),
            'Attack': stats.get('attack', None),
            'Defense': stats.get('defense', None),
            'Special Attack': stats.get('special-attack', None),
            'Special Defense': stats.get('special-defense', None),
            'Speed': stats.get('speed', None)
        }

        abilities = data.get('abilities', [])
        first_ability = abilities[0]['ability']['name'] if abilities else None
        print(first_ability)

        return {
            'url': pokemon_url,
            **normalized_stats,
            'Ability': first_ability
        }
    except Exception as e:
        logger.error(f"Error fetching details for {pokemon_url}: {e}")


