import * as React from 'react';
import {
  AlertTriangle,
  Eye,
  Trash2,
  Upload,
} from 'lucide-react';
import {
  ApiError,
  deleteDataSource,
  fetchDataSources,
  inspectDataSource,
  uploadDataSource,
} from '@/api/client';
import type { DataSourceInspectResponse, DataSourceItem } from '@/api/types';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  if (bytes < 1024 * 1024 * 1024) {
    return `${(bytes / (1024 * 1024)).toFixed(2)} MiB`;
  }
  return `${(bytes / (1024 * 1024 * 1024)).toFixed(2)} GiB`;
}

interface DataSourcesPageProps {
  refreshSignal?: number;
}

export function DataSourcesPage({ refreshSignal }: DataSourcesPageProps = {}) {
  const [items, setItems] = React.useState<DataSourceItem[]>([]);
  const [loading, setLoading] = React.useState(false);
  const [error, setError] = React.useState<string | null>(null);
  const [namespaceFilter, setNamespaceFilter] = React.useState('');
  const [tagFilter, setTagFilter] = React.useState('');

  const [uploadOpen, setUploadOpen] = React.useState(false);
  const [uploadName, setUploadName] = React.useState('');
  const [uploadNamespace, setUploadNamespace] = React.useState('');
  const [uploadNamespaces, setUploadNamespaces] = React.useState<string[]>([]);
  const [uploadFormat, setUploadFormat] = React.useState('auto');
  const [uploadTags, setUploadTags] = React.useState('');
  const [uploadFile, setUploadFile] = React.useState<File | null>(null);
  const [uploading, setUploading] = React.useState(false);
  const [uploadError, setUploadError] = React.useState<string | null>(null);

  const [inspected, setInspected] =
    React.useState<DataSourceInspectResponse | null>(null);
  const [inspectLoading, setInspectLoading] = React.useState(false);
  const [actionError, setActionError] = React.useState<string | null>(null);

  const load = React.useCallback(async () => {
    setLoading(true);
    try {
      const res = await fetchDataSources({
        namespace: namespaceFilter || undefined,
        tag: tagFilter || undefined,
      });
      setItems(res.data_sources);
      setError(null);
    } catch (err) {
      setError(
        err instanceof Error ? err.message : 'Failed to load data sources',
      );
    } finally {
      setLoading(false);
    }
  }, [namespaceFilter, tagFilter]);

  React.useEffect(() => {
    void load();
  }, [load]);

  React.useEffect(() => {
    if (refreshSignal && refreshSignal > 0) {
      void load();
    }
  }, [refreshSignal, load]);

  React.useEffect(() => {
    if (!uploadOpen) return;

    const controller = new AbortController();
    setUploadNamespaces([]);
    void fetchDataSources(undefined, controller.signal)
      .then(({ data_sources }) => {
        if (controller.signal.aborted) return;
        const namespaces = data_sources.map((item) => item.namespace).filter(Boolean);
        setUploadNamespaces([...new Set(namespaces)].sort());
      })
      .catch(() => {
        // Users can still enter a namespace if the list is unavailable.
      });
    return () => controller.abort();
  }, [uploadOpen]);

  const handleUploadSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!uploadFile) {
      setUploadError('Select a CSV, JSON array, or NDJSON file to upload.');
      return;
    }
    const cleanName = uploadName.trim();
    if (!cleanName) {
      setUploadError('Dataset name is required.');
      return;
    }
    const cleanNamespace = uploadNamespace.trim();
    if (!cleanNamespace) {
      setUploadError('Namespace is required.');
      return;
    }

    setUploading(true);
    setUploadError(null);
    try {
      await uploadDataSource({
        file: uploadFile,
        name: cleanName,
        namespace: cleanNamespace,
        format: uploadFormat === 'auto' ? undefined : uploadFormat,
        tags: uploadTags.trim() || undefined,
      });
      setUploadOpen(false);
      setUploadName('');
      setUploadNamespace('');
      setUploadTags('');
      setUploadFile(null);
      await load();
    } catch (err) {
      setUploadError(
        err instanceof ApiError
          ? err.message
          : 'Failed to upload dataset feed.',
      );
    } finally {
      setUploading(false);
    }
  };

  const handleInspect = async (name: string) => {
    setInspectLoading(true);
    setActionError(null);
    try {
      const res = await inspectDataSource(name, 5);
      setInspected(res);
    } catch (err) {
      setActionError(
        err instanceof Error ? err.message : 'Failed to inspect dataset',
      );
    } finally {
      setInspectLoading(false);
    }
  };

  const handleDelete = async (item: DataSourceItem) => {
    setActionError(null);
    try {
      await deleteDataSource(item.id);
      if (inspected?.data_source.id === item.id) {
        setInspected(null);
      }
      await load();
    } catch (err) {
      setActionError(
        err instanceof Error ? err.message : 'Failed to delete dataset',
      );
    }
  };

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4">
        <p className="text-xs text-[var(--text-secondary)]">
          Content-addressed CSV, JSON array, and NDJSON feeds bound via{' '}
          <code className="font-mono">dataset://&lt;name&gt;</code> for memory-mapped HA leasing.
        </p>
        <div className="flex items-center gap-2">
          <Button size="sm" onClick={() => setUploadOpen(true)}>
            <Upload className="h-4 w-4 mr-1.5" />
            Upload Dataset
          </Button>
        </div>
      </div>

      {(error || actionError) && (
        <Alert variant="destructive">
          <AlertTriangle className="h-4 w-4" />
          <AlertTitle>Data Source Error</AlertTitle>
          <AlertDescription>{error ?? actionError}</AlertDescription>
        </Alert>
      )}

      <Card>
        <CardHeader className="pb-3">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <CardTitle className="text-base">Registered Datasets</CardTitle>
            <div className="flex flex-wrap items-center gap-2">
              <Input
                placeholder="Filter namespace..."
                value={namespaceFilter}
                onChange={(e) => setNamespaceFilter(e.target.value)}
                className="w-44 h-8 text-xs"
              />
              <Input
                placeholder="Filter tag..."
                value={tagFilter}
                onChange={(e) => setTagFilter(e.target.value)}
                className="w-36 h-8 text-xs"
              />
            </div>
          </div>
        </CardHeader>
        <CardContent>
          {items.length === 0 ? (
            <div className="py-10 text-center text-sm text-muted-foreground">
              {loading
                ? 'Loading registered datasets...'
                : 'No datasets registered yet. Upload a CSV or JSON/NDJSON feed to reference it with dataset://<name>.'}
            </div>
          ) : (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Name / URI</TableHead>
                  <TableHead>Namespace</TableHead>
                  <TableHead>Format</TableHead>
                  <TableHead className="text-right">Rows</TableHead>
                  <TableHead className="text-right">Size</TableHead>
                  <TableHead>Index</TableHead>
                  <TableHead>Headers</TableHead>
                  <TableHead>Tags</TableHead>
                  <TableHead>SHA-256</TableHead>
                  <TableHead className="text-right">Actions</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {items.map((item) => (
                  <TableRow key={item.id}>
                    <TableCell>
                      <div className="font-medium">{item.name}</div>
                      <div className="text-xs text-muted-foreground font-mono">
                        dataset://{item.name}
                      </div>
                    </TableCell>
                    <TableCell>{item.namespace}</TableCell>
                    <TableCell>
                      <Badge variant="outline">{item.format}</Badge>
                    </TableCell>
                    <TableCell className="text-right font-mono">
                      {item.row_count.toLocaleString()}
                    </TableCell>
                    <TableCell className="text-right font-mono text-xs">
                      {formatBytes(item.byte_size)}
                    </TableCell>
                    <TableCell className="text-xs">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <Badge variant="outline" className="font-mono text-ui-11">
                          {item.index_format ?? 'elias_fano'}
                        </Badge>
                        {item.index_byte_size && item.index_byte_size > 0 ? (
                          <span className="font-mono text-muted-foreground">
                            {formatBytes(item.index_byte_size)}
                          </span>
                        ) : null}
                      </div>
                    </TableCell>
                    <TableCell className="max-w-xs truncate text-xs font-mono">
                      {item.headers.join(', ')}
                    </TableCell>
                    <TableCell>
                      <div className="flex flex-wrap gap-1">
                        {item.tags.map((t) => (
                          <Badge key={t} variant="secondary" className="text-xs">
                            {t}
                          </Badge>
                        ))}
                      </div>
                    </TableCell>
                    <TableCell className="font-mono text-xs text-muted-foreground">
                      {item.sha256.slice(0, 12)}…
                    </TableCell>
                    <TableCell className="text-right">
                      <div className="flex justify-end gap-1">
                        <Button
                          variant="ghost"
                          size="sm"
                          aria-label={`Inspect ${item.name}`}
                          onClick={() => void handleInspect(item.name)}
                          disabled={inspectLoading}
                        >
                          <Eye className="h-4 w-4" />
                        </Button>
                        <Button
                          variant="ghost"
                          size="sm"
                          aria-label={`Delete ${item.name}`}
                          onClick={() => void handleDelete(item)}
                        >
                          <Trash2 className="h-4 w-4 text-destructive" />
                        </Button>
                      </div>
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          )}
        </CardContent>
      </Card>

      {inspected && (
        <Card>
          <CardHeader className="pb-2">
            <div className="flex items-center justify-between">
              <CardTitle className="text-base">
                Preview: {inspected.data_source.name} (
                {inspected.sampled_count} of{' '}
                {inspected.data_source.row_count.toLocaleString()} rows)
              </CardTitle>
              <Button
                variant="ghost"
                size="sm"
                onClick={() => setInspected(null)}
              >
                Close
              </Button>
            </div>
          </CardHeader>
          <CardContent className="space-y-3">
            <div className="flex flex-wrap gap-2">
              <Badge variant="secondary" className="font-mono text-xs">
                index: {inspected.index_format ?? inspected.data_source.index_format ?? 'elias_fano'}
              </Badge>
              {(inspected.index_byte_size ?? inspected.data_source.index_byte_size ?? 0) > 0 && (
                <Badge variant="secondary" className="font-mono text-xs">
                  index size:{' '}
                  {formatBytes(
                    inspected.index_byte_size ?? inspected.data_source.index_byte_size ?? 0,
                  )}
                </Badge>
              )}
              {Object.entries(inspected.inferred_schema).map(([col, typ]) => (
                <Badge key={col} variant="outline" className="font-mono text-xs">
                  {col}: {typ}
                </Badge>
              ))}
            </div>
            <pre className="rounded-md bg-muted p-3 text-xs overflow-x-auto">
              {JSON.stringify(inspected.sample_rows, null, 2)}
            </pre>
          </CardContent>
        </Card>
      )}

      <Dialog open={uploadOpen} onOpenChange={setUploadOpen}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Upload Data Source Feed</DialogTitle>
            <DialogDescription>
              Stream a CSV, JSON array, or NDJSON dataset into content-addressed
              storage.
            </DialogDescription>
          </DialogHeader>
          <form onSubmit={(e) => void handleUploadSubmit(e)} className="space-y-4">
            {uploadError && (
              <Alert variant="destructive">
                <AlertTriangle className="h-4 w-4" />
                <AlertDescription>{uploadError}</AlertDescription>
              </Alert>
            )}
            <div className="space-y-1.5">
              <label className="text-xs font-medium" htmlFor="ds-name-input">
                Dataset Name
              </label>
              <Input
                id="ds-name-input"
                placeholder="users_prod"
                value={uploadName}
                onChange={(e) => setUploadName(e.target.value)}
                required
              />
            </div>
            <div className="grid grid-cols-2 gap-3">
              <div className="space-y-1.5">
                <label className="text-xs font-medium" htmlFor="ds-ns-input">
                  Namespace
                </label>
                <div className="flex gap-2">
                  <Input
                    id="ds-ns-input"
                    value={uploadNamespace}
                    onChange={(e) => setUploadNamespace(e.target.value)}
                    placeholder="Enter name"
                    className="min-w-0"
                    required
                  />
                  {uploadNamespaces.length > 0 && (
                    <Select
                      value={uploadNamespaces.includes(uploadNamespace) ? uploadNamespace : ''}
                      onValueChange={setUploadNamespace}
                    >
                      <SelectTrigger aria-label="Select existing namespace" className="w-auto shrink-0 px-2">
                        Existing
                      </SelectTrigger>
                      <SelectContent>
                        {uploadNamespaces.map((namespace) => (
                          <SelectItem key={namespace} value={namespace}>{namespace}</SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  )}
                </div>
              </div>
              <div className="space-y-1.5">
                <label className="text-xs font-medium">Format</label>
                <Select value={uploadFormat} onValueChange={setUploadFormat}>
                  <SelectTrigger>
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="auto">Auto-detect</SelectItem>
                    <SelectItem value="csv">CSV</SelectItem>
                    <SelectItem value="json">JSON / NDJSON</SelectItem>
                  </SelectContent>
                </Select>
              </div>
            </div>
            <div className="space-y-1.5">
              <label className="text-xs font-medium" htmlFor="ds-tags-input">
                Tags (comma-separated)
              </label>
              <Input
                id="ds-tags-input"
                placeholder="prod, customers"
                value={uploadTags}
                onChange={(e) => setUploadTags(e.target.value)}
              />
            </div>
            <div className="space-y-1.5">
              <label className="text-xs font-medium" htmlFor="ds-file-input">
                Feed File
              </label>
              <Input
                id="ds-file-input"
                type="file"
                accept=".csv,.json,.ndjson,.jsonl"
                onChange={(e) =>
                  setUploadFile(e.target.files?.[0] ?? null)
                }
                required
              />
            </div>
            <DialogFooter>
              <Button
                type="button"
                variant="outline"
                onClick={() => setUploadOpen(false)}
              >
                Cancel
              </Button>
              <Button type="submit" disabled={uploading}>
                {uploading ? 'Uploading...' : 'Upload'}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </div>
  );
}
