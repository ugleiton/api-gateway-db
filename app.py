import asyncio
from typing import Awaitable, Callable
import aiotrino
import pandas as pd
from aiohttp import web
import logging
import os
import re
import sys
from io import BytesIO


logger = logging.getLogger("asyncio")
logger.setLevel(logging.DEBUG)

TRINO_HOST = os.getenv('TRINO_HOST') or 'localhost'
TRINO_PORT = int(os.getenv('TRINO_PORT') or '8080')
TOKEN_AUTH = os.getenv('TOKEN_AUTH')

# Data (opcional) e hora no início do valor, sem o fuso que vem depois
DATETIME_WITHOUT_TZ = re.compile(r'(?:\S+ )?\d{2}:\d{2}:\d{2}(?:\.\d+)?')

async def handle_query(request):
    body = await request.json()
    type = request.match_info.get('type')
    query = body['query']
    print(f"run: {type} for query : {query}")
    conn = aiotrino.dbapi.connect(host=TRINO_HOST, port=TRINO_PORT, user="sync")
    try:
        cursor = await conn.cursor()
        await cursor.execute(query)
        result = await cursor.fetchall()
        description = cursor.description
    finally:
        await conn.close()
    rows = remove_tz_from_rows(result, [desc[1] for desc in description])
    columns = [desc[0] for desc in description]
    print(f"return: {len(rows)} rows for query : {query}")
    df = pd.DataFrame(rows, columns=columns)
    return await format_type(df, type)

async def format_type(df: pd.DataFrame, type: str):
    
    if type == 'csv':
        csv = df.to_csv(index=False)
        response = web.Response(body=csv, content_type="text/csv")
        response.headers['Content-Disposition'] = "attachment; filename=resultado.csv"
        return response
    elif type == 'xlsx':
        output_response = BytesIO()
        filename = 'resultado.xlsx'
        with pd.ExcelWriter(output_response, engine='xlsxwriter') as writer:
            df.to_excel(writer, sheet_name='dados', index=False)
        response = web.Response(body=output_response.getvalue(), content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
        response.headers['Content-Disposition'] = f"attachment; filename={filename}"
        return response
    elif type == 'json':
        json_data = df.to_json(orient='records')
        return web.Response(body=json_data, content_type='application/json')

    response = web.Response(text='Tipo não identificado')
    return response

@web.middleware
async def auth_middleware(
    request: web.Request,
    handler: Callable[[web.Request], Awaitable[web.StreamResponse]],
) -> web.StreamResponse:
    try:
        token = request.headers.get('Authorization', None)
        if token != TOKEN_AUTH:
            raise web.HTTPForbidden(text="token nao autorizado")
        return await handler(request)
    except:
        raise

async def auth(request):
    print(f"classe:{request.headers['Host']}")

def remove_tz_from_rows(rows, column_types):
    tz_columns = [
        index for index, column_type in enumerate(column_types)
        if column_type.endswith('with time zone')
    ]
    for row in rows:
        for column in tz_columns:
            if row[column] is not None:
                row[column] = remove_tz(row[column])
    return rows

def remove_tz(value: str) -> str:
    match = DATETIME_WITHOUT_TZ.match(value)
    return match.group() if match else value

def check_env():
    for name, default in (('TRINO_HOST', TRINO_HOST), ('TRINO_PORT', TRINO_PORT)):
        if not os.getenv(name):
            logger.warning(f"AVISO: variável de ambiente {name} não informada, usando o padrão '{default}'")
    if not TOKEN_AUTH:
        raise RuntimeError('variável de ambiente obrigatória TOKEN_AUTH não informada')

async def init_app():
    check_env()
    app = web.Application(middlewares=[auth_middleware],logger=logger)
    app.add_routes([
        web.post('/query/{type}', handle_query)
    ])
    return app

if __name__ == '__main__':
    loop = asyncio.get_event_loop()
    try:
        app = loop.run_until_complete(init_app())
    except RuntimeError as e:
        sys.exit(f"ERRO: {e}")
    web.run_app(app, port=8000)
