"""Private Sheets transport for the one-job pilot."""

import json


TABS = {'Batches': 1339940474, 'Results': 1656685639}
HEADERS = {
    'Batches': ['Batch ID', 'Item ID', 'Pass', 'Status', 'Job Title', 'Evidence'],
    'Results': ['Batch ID', 'Item ID', 'Pass', 'Decision', 'Reason',
                'Supporting Evidence', 'Delivery Status'],
}
MAX_TEST_ROWS = 500


class PilotExchange:
    def __init__(self, service, exchange_id, destination_id):
        if not exchange_id or exchange_id == destination_id:
            raise ValueError('Pilot exchange must be separate from the publication destination')
        self.sheet = service.spreadsheets()
        self.id = exchange_id
        meta = self.sheet.get(
            spreadsheetId=self.id,
            fields='spreadsheetId,properties(title),sheets(properties(sheetId,title))',
        ).execute()
        found = {s['properties']['title']: s['properties']['sheetId'] for s in meta['sheets']}
        if (meta['spreadsheetId'] != self.id or
                meta['properties']['title'] != 'Job Search Helper - Private AI Review Exchange'
                or found != TABS):
            raise ValueError('The authorized private exchange identity did not match')
        for tab, headers in HEADERS.items():
            end = 'F1' if tab == 'Batches' else 'G1'
            if self._values(f'{tab}!A1:{end}') != [headers]:
                raise ValueError('Pilot exchange headers changed')

    def _values(self, a1):
        return self.sheet.values().get(spreadsheetId=self.id, range=a1).execute().get('values', [])

    def _rows(self, tab, batch):
        end = 'F' if tab == 'Batches' else 'G'
        rows = self._values(f'{tab}!A1:{end}{MAX_TEST_ROWS}')
        if len(rows) >= MAX_TEST_ROWS:
            raise ValueError('Pilot exchange exceeded its bounded row window')
        return [(i, current) for i, current in enumerate(rows, 1)
                if current and current[0] == batch]

    def _update(self, *requests):
        return self.sheet.batchUpdate(spreadsheetId=self.id,
                                      body={'requests': list(requests)}).execute()

    def _markers(self):
        response = self.sheet.get(
            spreadsheetId=self.id, fields='namedRanges(namedRangeId)',
        ).execute()
        return {item['namedRangeId'] for item in response.get('namedRanges', [])}

    @staticmethod
    def _cells(row):
        return [{'userEnteredValue': {'numberValue' if isinstance(v, int) else 'stringValue': v}}
                for v in row]

    def offer(self, batch, item, stage, title, evidence):
        rows = self._rows('Batches', batch)
        if rows:
            if len(rows) != 1 or rows[0][1][:3] != [batch, item, str(stage)]:
                raise ValueError('Pilot batch has duplicate or conflicting rows')
            return
        row = [batch, item, stage, f'READY [{batch}]', title, json.dumps(evidence, ensure_ascii=False)]
        # The id and append are applied together. A lost acknowledgement is
        # reconciled by readback, and the same id cannot create another row.
        marker = batch.replace('-', '_')
        self._update(
            {'addNamedRange': {'namedRange': {
                'name': marker, 'namedRangeId': marker,
                'range': {'sheetId': TABS['Batches'], 'startRowIndex': 0,
                          'endRowIndex': 1, 'startColumnIndex': 0, 'endColumnIndex': 1},
            }}},
            {'appendCells': {'sheetId': TABS['Batches'], 'fields': 'userEnteredValue',
                             'rows': [{'values': self._cells(row)}]}},
        )
        rows = self._rows('Batches', batch)
        if len(rows) != 1 or rows[0][1][:3] != [batch, item, str(stage)]:
            raise RuntimeError('Pilot offer could not be read back')

    def result(self, batch, item, stage):
        rows = self._rows('Results', batch)
        if not rows:
            return None
        if len(rows) != 1:
            raise ValueError('Duplicate pilot results require reconciliation')
        number, row = rows[0]
        if row[:3] != [batch, item, str(stage)] or not 6 <= len(row) <= 7:
            raise ValueError('Result belongs to a different pilot item or pass')
        if batch.replace('-', '_') + '_SAVED' not in self._markers():
            raise ValueError('Result has no committed web submission marker')
        return number, row

    def verify_handoff(self, batch, item, stage):
        rows = self._rows('Batches', batch)
        marker = batch.replace('-', '_')
        markers = self._markers()
        committed = (marker in markers or marker + '_SAVED' in markers
                     or any(value.startswith(marker + '_CLAIM_') for value in markers))
        if len(rows) != 1 or rows[0][1][:3] != [batch, item, str(stage)] or not committed:
            raise ValueError('Saved web result is missing its exact downstream handoff')

    def receipt(self, batch, item, stage, status):
        current = self.result(batch, item, stage)
        if current is None:
            raise ValueError('The result disappeared before a delivery receipt')
        _, row = current
        if len(row) == 7 and row[6] == status:
            return
        expected = f'Awaiting Collector host [{batch}]'
        if len(row) != 7 or row[6] != expected:
            raise ValueError('Pilot result already has a different delivery receipt')
        # Match the unique acknowledgement token, never a physical row.
        self._update({'findReplace': {
            'find': expected, 'replacement': status, 'matchEntireCell': True,
            'matchCase': True,
            'range': {'sheetId': TABS['Results'], 'startRowIndex': 1,
                      'endRowIndex': MAX_TEST_ROWS, 'startColumnIndex': 6, 'endColumnIndex': 7},
        }})
        saved = self.result(batch, item, stage)
        if not saved or saved[1] != row[:6] + [status]:
            raise RuntimeError('Pilot delivery receipt could not be read back')
