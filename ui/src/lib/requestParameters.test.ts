import { expect, it } from 'vitest';
import { collectParameters, requestParameters } from './requestParameters';

it('reads HTTP inputs and suppresses literal authorization defaults', () => {
  const rows = collectParameters(`
test: testcase.inputs
config:
  variables: { item: default-item }
scenario:
  - name: lookup
    protocol: http
    endpoint: https://example.test/items/{{item}}
    query_params: { size: small }
    headers: { Authorization: "Bearer private", X-Trace: trace }
`);
  expect(rows).toEqual(expect.arrayContaining([
    expect.objectContaining({ kind: 'variable', name: 'item', value: 'default-item' }),
    expect.objectContaining({ kind: 'params', name: 'size', value: 'small' }),
    expect.objectContaining({ kind: 'headers', name: 'Authorization', secret: true, value: '' }),
  ]));
  const edits = rows.map((r) => r.name === 'size' ? { ...r, enabled: true, value: 'large' } : r);
  expect(requestParameters(edits)).toEqual({ variables: {}, requests: { lookup: { params: { size: 'large' } } } });
});
