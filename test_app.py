import os
import unittest
import zipfile
from io import BytesIO
from unittest.mock import patch

from aiohttp.test_utils import TestClient, TestServer

import app

TOKEN = 'token-de-teste'


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.description = [
            (name, type, None, None, None, None, None)
            for name, type in conn.columns
        ]

    async def execute(self, query):
        if self.conn.error:
            raise self.conn.error

    async def fetchall(self):
        return self.conn.rows


class FakeConnection:
    def __init__(self, columns, rows, error=None):
        self.columns = columns
        self.rows = rows
        self.error = error
        self.closed = False

    async def cursor(self):
        return FakeCursor(self)

    async def close(self):
        self.closed = True


class ApiTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.conn = FakeConnection(
            [('id', 'integer'), ('criado_em', 'timestamp(3) with time zone')],
            [[1, '2023-01-01 10:00:00.000 UTC'], [2, None]],
        )
        for patcher in (
            patch.dict(os.environ, {'TRINO_HOST': 'trino', 'TRINO_PORT': '8080'}),
            patch.object(app, 'TOKEN_AUTH', TOKEN),
            patch.object(app.aiotrino.dbapi, 'connect', lambda **kwargs: self.conn),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.client = TestClient(TestServer(await app.init_app()))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)

    async def query(self, type, token=TOKEN):
        headers = {'Authorization': token} if token else {}
        return await self.client.post(
            f'/query/{type}', json={'query': 'SELECT 1'}, headers=headers
        )

    async def test_rejects_missing_or_wrong_token(self):
        for token in (None, 'errado'):
            with self.subTest(token=token):
                self.assertEqual((await self.query('json', token)).status, 403)

    async def test_json_without_time_zone(self):
        response = await self.query('json')
        self.assertEqual(response.status, 200)
        self.assertEqual(await response.json(), [
            {'id': 1, 'criado_em': '2023-01-01 10:00:00.000'},
            {'id': 2, 'criado_em': None},
        ])

    async def test_csv(self):
        response = await self.query('csv')
        self.assertEqual(response.status, 200)
        self.assertEqual(
            await response.text(), 'id,criado_em\n1,2023-01-01 10:00:00.000\n2,\n'
        )

    async def test_xlsx(self):
        response = await self.query('xlsx')
        self.assertEqual(response.status, 200)
        self.assertIn('resultado.xlsx', response.headers['Content-Disposition'])
        with zipfile.ZipFile(BytesIO(await response.read())) as workbook:
            self.assertIn('name="dados"', workbook.read('xl/workbook.xml').decode())
            strings = workbook.read('xl/sharedStrings.xml').decode()
        self.assertIn('criado_em', strings)
        self.assertIn('2023-01-01 10:00:00.000', strings)

    async def test_closes_connection_on_success(self):
        await self.query('json')
        self.assertTrue(self.conn.closed)

    async def test_closes_connection_on_trino_error(self):
        self.conn.error = RuntimeError('falha no Trino')
        with self.assertLogs('aiohttp.server', level='ERROR'):
            response = await self.query('json')
        self.assertEqual(response.status, 500)
        self.assertTrue(self.conn.closed)


class InitAppTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        patcher = patch.dict(os.environ, {'TRINO_HOST': 'trino', 'TRINO_PORT': '8080'})
        patcher.start()
        self.addCleanup(patcher.stop)

    async def test_requires_token(self):
        for token in (None, ''):
            with self.subTest(token=token), patch.object(app, 'TOKEN_AUTH', token):
                with self.assertRaisesRegex(RuntimeError, 'TOKEN_AUTH'):
                    await app.init_app()

    async def test_warns_about_missing_trino_variables(self):
        for name in ('TRINO_HOST', 'TRINO_PORT'):
            with self.subTest(name=name), patch.object(app, 'TOKEN_AUTH', TOKEN), \
                    patch.dict(os.environ, {name: ''}):
                with self.assertLogs(app.logger, level='WARNING') as logs:
                    await app.init_app()
                self.assertEqual(len(logs.output), 1)
                self.assertIn(name, logs.output[0])


class RemoveTzTest(unittest.TestCase):
    def test_formats(self):
        cases = {
            '2023-01-01 10:00:00.000 UTC': '2023-01-01 10:00:00.000',
            '2023-01-01 10:00:00 -03:00': '2023-01-01 10:00:00',
            '2023-01-01 10:00:00.123456 America/Sao_Paulo': '2023-01-01 10:00:00.123456',
            '10:00:00.000-03:00': '10:00:00.000',
            '10:00:00+05:30': '10:00:00',
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(app.remove_tz(value), expected)

    def test_keeps_other_columns(self):
        rows = [['obs: ligar no ramal-12345', '2023-01-01 10:00:00.000 UTC']]
        result = app.remove_tz_from_rows(rows, ['varchar', 'varchar'])
        self.assertEqual(
            result, [['obs: ligar no ramal-12345', '2023-01-01 10:00:00.000 UTC']]
        )

    def test_value_after_initial_nulls(self):
        rows = [[None], [None], [None], ['2023-01-01 10:00:00.000 UTC']]
        result = app.remove_tz_from_rows(rows, ['timestamp(3) with time zone'])
        self.assertEqual(result, [[None], [None], [None], ['2023-01-01 10:00:00.000']])


if __name__ == '__main__':
    unittest.main()
