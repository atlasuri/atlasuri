import { isText, oneOf, usePreference } from '@/lib/preferences';
import * as React from 'react';
import {
  AlertTriangle,
  Braces,
  CheckCircle2,
  KeyRound,
  Lock,
  Network,
  Pencil,
  Plus,
  ShieldCheck,
  Trash2,
  Upload,
} from 'lucide-react';
import {
  ApiError,
  createProfile,
  deleteEnvironment,
  deleteProfile,
  fetchEnvironments,
  fetchProfiles,
  updateProfile,
  validateTlsProfile,
} from '@/api/client';
import type {
  AuthProfileType,
  AuthProfileView,
  ConnectionProfileView,
  ConnectionProtocol,
  EnvironmentSummary,
  ProfileKind,
  TlsProfileView,
  TlsValidationResult,
  VariableProfileView,
  VariableValueType,
} from '@/api/types';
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
import { Switch } from '@/components/ui/switch';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';

const REDACTED = '[REDACTED]';

function readFileAsText(file: File, onLoad: (text: string) => void) {
  const reader = new FileReader();
  reader.onload = () => {
    if (typeof reader.result === 'string') {
      onLoad(reader.result);
    }
  };
  reader.readAsText(file);
}

export function ProfilesPage() {
  const [environments, setEnvironments] = React.useState<EnvironmentSummary[]>([
    { name: 'default', auth_count: 0, tls_count: 0, connection_count: 0 },
  ]);
  const [selectedEnv, setSelectedEnv] = usePreference('atlasuri-profiles-environment', 'default', isText);
  const [activeKind, setActiveKind] = usePreference<ProfileKind>('atlasuri-profiles-kind', 'connections', oneOf('connections', 'auth', 'tls', 'variables'));

  const [connections, setConnections] = React.useState<ConnectionProfileView[]>([]);
  const [authProfiles, setAuthProfiles] = React.useState<AuthProfileView[]>([]);
  const [tlsProfiles, setTlsProfiles] = React.useState<TlsProfileView[]>([]);
  const [variables, setVariables] = React.useState<VariableProfileView[]>([]);
  const [scopeFilter, setScopeFilter] = React.useState<string>('__all__');
  const [defaultAuthNames, setDefaultAuthNames] = React.useState<string[]>([]);
  const [defaultTlsNames, setDefaultTlsNames] = React.useState<string[]>([]);

  const [loading, setLoading] = React.useState(false);
  const [loadError, setLoadError] = React.useState<string | null>(null);

  // New environment modal
  const [newEnvOpen, setNewEnvOpen] = React.useState(false);
  const [newEnvName, setNewEnvName] = React.useState('');

  const [removeEnv, setRemoveEnv] = React.useState<string | null>(null);
  const [removeEnvError, setRemoveEnvError] = React.useState<string | null>(null);
  const [removingEnv, setRemovingEnv] = React.useState(false);

  const handleRemoveEnvironment = async () => {
    if (!removeEnv) return;
    setRemovingEnv(true);
    setRemoveEnvError(null);
    try {
      await deleteEnvironment(removeEnv);
      if (draftEnv.current === removeEnv) draftEnv.current = null;
      setEnvironments((items) => items.filter((env) => env.name !== removeEnv));
      setSelectedEnv((selection) => selection === removeEnv ? 'default' : selection);
      setRemoveEnv(null);
    } catch (error) {
      setRemoveEnvError(error instanceof Error ? error.message : 'Failed to delete environment');
    } finally {
      setRemovingEnv(false);
    }
  };

  // Connection modal state
  const [connDialogOpen, setConnDialogOpen] = React.useState(false);
  const [editingConn, setEditingConn] = React.useState<ConnectionProfileView | null>(null);
  const [connName, setConnName] = React.useState('');
  const [connProtocol, setConnProtocol] = React.useState<ConnectionProtocol>('http');
  const [connBaseUrl, setConnBaseUrl] = React.useState('');
  const [connEndpoint, setConnEndpoint] = React.useState('');
  const [connUrl, setConnUrl] = React.useState('');
  const [connHost, setConnHost] = React.useState('');
  const [connPort, setConnPort] = React.useState('');
  const [connDatabase, setConnDatabase] = React.useState('');
  const [connBindDn, setConnBindDn] = React.useState('');
  const [connBaseDn, setConnBaseDn] = React.useState('');
  const [kafkaSettings, setKafkaSettings] = React.useState('');
  const [connBrokers, setConnBrokers] = React.useState('');
  const [connTopic, setConnTopic] = React.useState('');
  const [connNodes, setConnNodes] = React.useState('');
  const [connKeyspace, setConnKeyspace] = React.useState('');
  const [connContainer, setConnContainer] = React.useState('');
  const [connEndpoints, setConnEndpoints] = React.useState('');
  const [connCollection, setConnCollection] = React.useState('');
  const [connRegion, setConnRegion] = React.useState('');
  const [connConnectionString, setConnConnectionString] = React.useState('');
  const [connProto, setConnProto] = React.useState('');
  const [connAuthProfile, setConnAuthProfile] = React.useState('__none__');
  const [connTlsProfile, setConnTlsProfile] = React.useState('__none__');
  const [connMaxConns, setConnMaxConns] = React.useState('');
  const [connAcquireTimeout, setConnAcquireTimeout] = React.useState('');
  const [connCookieMode, setConnCookieMode] = React.useState<'per_vu' | 'none'>('per_vu');
  const [connChannels, setConnChannels] = React.useState('');
  const [connTimeout, setConnTimeout] = React.useState('');
  const [connHeadersJson, setConnHeadersJson] = React.useState('');

  // Auth modal state
  const [authDialogOpen, setAuthDialogOpen] = React.useState(false);
  const [editingAuth, setEditingAuth] = React.useState<AuthProfileView | null>(null);
  const [authName, setAuthName] = React.useState('');
  const [authType, setAuthType] = React.useState<AuthProfileType>('bearer');
  const [authToken, setAuthToken] = React.useState('');
  const [authUsername, setAuthUsername] = React.useState('');
  const [authPassword, setAuthPassword] = React.useState('');
  const [authKey, setAuthKey] = React.useState('');
  const [authHeader, setAuthHeader] = React.useState('X-API-Key');
  const [authQueryParam, setAuthQueryParam] = React.useState('');
  const [authPrefix, setAuthPrefix] = React.useState('');
  const [authTokenUrl, setAuthTokenUrl] = React.useState('');
  const [authClientId, setAuthClientId] = React.useState('');
  const [authClientSecret, setAuthClientSecret] = React.useState('');
  const [authScope, setAuthScope] = React.useState('');
  const [authMethod, setAuthMethod] = React.useState<'client_secret_basic' | 'client_secret_post'>(
    'client_secret_basic',
  );
  const [authTlsProfile, setAuthTlsProfile] = React.useState('__none__');
  const [authRetry401, setAuthRetry401] = React.useState(true);
  const [authTokenJsonPath, setAuthTokenJsonPath] = React.useState('token');
  const [authExpiresJsonPath, setAuthExpiresJsonPath] = React.useState('');
  const [authBodyJson, setAuthBodyJson] = React.useState('');
  const [authEntraCredential, setAuthEntraCredential] = React.useState('azure_cli');
  const [authTenantId, setAuthTenantId] = React.useState('');
  const [authCertPath, setAuthCertPath] = React.useState('');
  const [authTokenFilePath, setAuthTokenFilePath] = React.useState('');

  // TLS modal state
  const [tlsDialogOpen, setTlsDialogOpen] = React.useState(false);
  const [editingTls, setEditingTls] = React.useState<TlsProfileView | null>(null);
  const [tlsName, setTlsName] = React.useState('');
  const [tlsCaPem, setTlsCaPem] = React.useState('');
  const [tlsClientCertPem, setTlsClientCertPem] = React.useState('');
  const [tlsClientKeyPem, setTlsClientKeyPem] = React.useState('');
  const [tlsDomainName, setTlsDomainName] = React.useState('');
  const [tlsInsecure, setTlsInsecure] = React.useState(false);
  const [tlsStarttls, setTlsStarttls] = React.useState(false);
  const [tlsValidation, setTlsValidation] = React.useState<TlsValidationResult | null>(null);
  const [tlsValidating, setTlsValidating] = React.useState(false);

  // Variable modal state
  const [varDialogOpen, setVarDialogOpen] = React.useState(false);
  const [editingVar, setEditingVar] = React.useState<VariableProfileView | null>(null);
  const [varName, setVarName] = React.useState('');
  const [varScope, setVarScope] = React.useState('*');
  const [varType, setVarType] = React.useState<VariableValueType>('string');
  const [varSecret, setVarSecret] = React.useState(false);
  const [varValueInput, setVarValueInput] = React.useState('');
  const [varBoolValue, setVarBoolValue] = React.useState(false);
  const [varDescription, setVarDescription] = React.useState('');

  // Shared save/delete state
  const [saving, setSaving] = React.useState(false);
  const [formError, setFormError] = React.useState<string | null>(null);

  const [deleteTarget, setDeleteTarget] = React.useState<{
    kind: ProfileKind;
    name: string;
    scope?: string;
  } | null>(null);
  const [deleteConflictRefs, setDeleteConflictRefs] = React.useState<string[] | null>(null);
  const [deleteError, setDeleteError] = React.useState<string | null>(null);
  const [deleting, setDeleting] = React.useState(false);

  const draftEnv = React.useRef<string | null>(null);
  const loadSequence = React.useRef(0);
  const loadAll = React.useCallback(async () => {
    const sequence = ++loadSequence.current;
    setLoading(true);
    setLoadError(null);
    try {
      const [envs, conns, auths, tls, vars, defAuths, defTls] = await Promise.all([
        fetchEnvironments(),
        fetchProfiles<ConnectionProfileView>(selectedEnv, 'connections'),
        fetchProfiles<AuthProfileView>(selectedEnv, 'auth'),
        fetchProfiles<TlsProfileView>(selectedEnv, 'tls'),
        fetchProfiles<VariableProfileView>(selectedEnv, 'variables'),
        selectedEnv === 'default'
          ? Promise.resolve([])
          : fetchProfiles<AuthProfileView>('default', 'auth'),
        selectedEnv === 'default'
          ? Promise.resolve([])
          : fetchProfiles<TlsProfileView>('default', 'tls'),
      ]);

      if (loadSequence.current !== sequence) return;
      if (selectedEnv !== 'default' && !envs.some((env) => env.name === selectedEnv) &&
          draftEnv.current !== selectedEnv) {
        setSelectedEnv('default');
        return;
      }
      if (draftEnv.current && envs.some((env) => env.name === draftEnv.current)) {
        draftEnv.current = null;
      }
      setEnvironments((prev) => {
        const merged = [...envs];
        if (!merged.some((e) => e.name === selectedEnv)) {
          merged.push({
            name: selectedEnv,
            auth_count: auths.length,
            tls_count: tls.length,
            connection_count: conns.length,
            variable_count: vars.length,
          });
        }
        return merged.length > 0 ? merged : prev;
      });
      setConnections(conns);
      setAuthProfiles(auths);
      setTlsProfiles(tls);
      setVariables(Array.isArray(vars) ? vars : []);
      setDefaultAuthNames(
        Array.from(
          new Set([
            ...auths.map((a) => a.name),
            ...defAuths.map((a) => a.name),
          ]),
        ).sort(),
      );
      setDefaultTlsNames(
        Array.from(
          new Set([
            ...tls.map((t) => t.name),
            ...defTls.map((t) => t.name),
          ]),
        ).sort(),
      );
    } catch (err) {
      if (loadSequence.current === sequence) setLoadError(err instanceof Error ? err.message : 'Failed to load profiles');
    } finally {
      if (loadSequence.current === sequence) setLoading(false);
    }
  }, [selectedEnv, setSelectedEnv]);

  React.useEffect(() => {
    void loadAll();
  }, [loadAll]);

  const handleAddEnvironment = (e: React.FormEvent) => {
    e.preventDefault();
    const cleaned = newEnvName.trim();
    if (!cleaned || !/^[A-Za-z0-9._-]{1,128}$/.test(cleaned)) return;
    if (!environments.some((env) => env.name === cleaned)) {
      draftEnv.current = cleaned;
      setEnvironments((prev) => [
        ...prev,
        { name: cleaned, auth_count: 0, tls_count: 0, connection_count: 0 },
      ]);
    }
    setSelectedEnv(cleaned);
    setNewEnvName('');
    setNewEnvOpen(false);
  };

  // --- Connection Modal Handlers ---
  const openCreateConnection = () => {
    setEditingConn(null);
    setConnName('');
    setConnProtocol('http');
    setConnBaseUrl('');
    setConnEndpoint('');
    setConnUrl('');
    setConnHost('');
    setConnPort('');
    setConnDatabase('');
    setConnBindDn('');
    setConnBaseDn('');
    setKafkaSettings('');
    setConnBrokers('');
    setConnTopic('');
    setConnNodes('');
    setConnKeyspace('');
    setConnContainer('');
    setConnEndpoints('');
    setConnCollection('');
    setConnRegion('');
    setConnConnectionString('');
    setConnProto('');
    setConnAuthProfile('__none__');
    setConnTlsProfile('__none__');
    setConnMaxConns('');
    setConnAcquireTimeout('');
    setConnCookieMode('per_vu');
    setConnChannels('');
    setConnTimeout('');
    setConnHeadersJson('');
    setFormError(null);
    setConnDialogOpen(true);
  };

  const openEditConnection = (item: ConnectionProfileView) => {
    setEditingConn(item);
    setConnName(item.name);
    setConnProtocol(item.protocol);
    setConnBaseUrl(item.base_url ?? '');
    setConnEndpoint(item.endpoint ?? '');
    setConnUrl(item.url ?? '');
    setConnHost(item.host ?? '');
    setConnPort(item.port ? String(item.port) : '');
    setConnDatabase(item.database ?? '');
    setConnBindDn(item.bind_dn ?? '');
    setConnBaseDn(item.base_dn ?? '');
    const { security_protocol, sasl, namespace, connection_string, azure_entra, pkcs12_path, pkcs12_password } = item;
    setKafkaSettings(JSON.stringify({ security_protocol, sasl, namespace, connection_string, azure_entra, pkcs12_path, pkcs12_password }, null, 2));
    setConnBrokers((item.brokers ?? []).join(', '));
    setConnTopic(item.topic ?? '');
    setConnNodes((item.nodes ?? []).join(', '));
    setConnKeyspace(item.keyspace ?? '');
    setConnContainer(item.container ?? '');
    setConnEndpoints((item.endpoints ?? []).join(', '));
    setConnCollection(item.collection ?? '');
    setConnRegion(item.region ?? '');
    setConnConnectionString('');
    setConnProto(
      Array.isArray(item.proto) ? item.proto.join(', ') : (item.proto ?? ''),
    );
    setConnAuthProfile(item.auth_profile ?? '__none__');
    setConnTlsProfile(item.tls_profile ?? '__none__');
    setConnMaxConns(item.pool?.max_connections ? String(item.pool.max_connections) : '');
    setConnAcquireTimeout(item.pool?.acquire_timeout ?? '');
    setConnCookieMode(item.pool?.cookie_mode ?? 'per_vu');
    setConnChannels(item.pool?.channels ? String(item.pool.channels) : '');
    setConnTimeout(item.timeout ?? '');
    setConnHeadersJson(
      item.headers ? JSON.stringify(item.headers, null, 2) : '',
    );
    setFormError(null);
    setConnDialogOpen(true);
  };

  const handleSaveConnection = async (e: React.FormEvent) => {
    e.preventDefault();
    setSaving(true);
    setFormError(null);
    try {
      const payload: Record<string, unknown> = {
        protocol: connProtocol,
      };
      if (!editingConn) {
        payload.name = connName.trim();
      }
      if (connAuthProfile !== '__none__') {
        payload.auth_profile = connAuthProfile;
      }
      if (connTlsProfile !== '__none__') {
        payload.tls_profile = connTlsProfile;
      }

      const pool: Record<string, unknown> = {};
      if (connMaxConns.trim()) pool.max_connections = Number(connMaxConns.trim());
      if (connAcquireTimeout.trim()) pool.acquire_timeout = connAcquireTimeout.trim();
      if (connProtocol === 'http') pool.cookie_mode = connCookieMode;
      if ((connProtocol === 'grpc' || connProtocol === 'arrow_flight') && connChannels.trim()) {
        pool.channels = Number(connChannels.trim());
      }
      if (Object.keys(pool).length > 0) {
        payload.pool = pool;
      }

      if (connTimeout.trim()) payload.timeout = connTimeout.trim();

      if (connProtocol === 'http') {
        payload.base_url = connBaseUrl.trim();
        if (connHeadersJson.trim()) {
          payload.headers = JSON.parse(connHeadersJson) as Record<string, string>;
        }
      } else if (connProtocol === 'grpc' || connProtocol === 'arrow_flight') {
        payload.endpoint = connEndpoint.trim();
        if (connProtocol === 'grpc' && connProto.trim()) {
          const list = connProto
            .split(',')
            .map((s) => s.trim())
            .filter(Boolean);
          payload.proto = list.length === 1 ? list[0] : list;
        }
      } else if (connProtocol === 'postgres') {
        if (connUrl.trim()) payload.url = connUrl.trim();
        if (connHost.trim()) payload.host = connHost.trim();
        if (connPort.trim()) payload.port = Number(connPort.trim());
        if (connDatabase.trim()) payload.database = connDatabase.trim();
      } else if (connProtocol === 'ldap') {
        payload.endpoint = connEndpoint.trim();
        if (connBindDn.trim()) payload.bind_dn = connBindDn.trim();
        if (connBaseDn.trim()) payload.base_dn = connBaseDn.trim();
      } else if (connProtocol === 'kafka' || connProtocol === 'eventhub') {
        const security = JSON.parse(kafkaSettings.trim() || '{}');
        for (const key of ['security_protocol','sasl','namespace','connection_string','azure_entra','pkcs12_path','pkcs12_password']) {
          if (security[key] != null) payload[key] = security[key];
        }
        if (connProtocol === 'kafka') payload.brokers = connBrokers
          .split(',')
          .map((s) => s.trim())
          .filter(Boolean);
        if (connTopic.trim()) payload.topic = connTopic.trim();
      } else if (connProtocol === 'cassandra') {
        payload.nodes = connNodes
          .split(',')
          .map((s) => s.trim())
          .filter(Boolean);
        if (connKeyspace.trim()) payload.keyspace = connKeyspace.trim();
      } else if (connProtocol === 'cosmos') {
        if (connEndpoint.trim()) payload.endpoint = connEndpoint.trim();
        if (connConnectionString.trim()) {
          payload.connection_string = connConnectionString.trim();
        } else if (editingConn?.has_secret && editingConn.protocol === 'cosmos' && editingConn.connection_string) {
          payload.connection_string = REDACTED;
        }
        if (connDatabase.trim()) payload.database = connDatabase.trim();
        if (connContainer.trim()) payload.container = connContainer.trim();
        if (connRegion.trim()) payload.region = connRegion.trim();
      } else if (connProtocol === 'solr') {
        const eps = connEndpoints
          .split(/[,\n]/)
          .map((s) => s.trim())
          .filter(Boolean);
        if (eps.length > 0) {
          payload.endpoints = eps;
        }
        if (connBaseUrl.trim()) {
          payload.base_url = connBaseUrl.trim();
        }
        if (connCollection.trim()) {
          payload.collection = connCollection.trim();
        }
        if (connHeadersJson.trim()) {
          payload.headers = JSON.parse(connHeadersJson) as Record<string, string>;
        }
      }

      if (editingConn) {
        await updateProfile(selectedEnv, 'connections', editingConn.name, payload);
      } else {
        await createProfile(selectedEnv, 'connections', payload);
      }
      setConnDialogOpen(false);
      await loadAll();
    } catch (err) {
      setFormError(err instanceof Error ? err.message : 'Failed to save connection profile');
    } finally {
      setSaving(false);
    }
  };

  // --- Auth Modal Handlers ---
  const openCreateAuth = () => {
    setEditingAuth(null);
    setAuthName('');
    setAuthType('bearer');
    setAuthToken('');
    setAuthUsername('');
    setAuthPassword('');
    setAuthKey('');
    setAuthHeader('X-API-Key');
    setAuthQueryParam('');
    setAuthPrefix('');
    setAuthTokenUrl('');
    setAuthClientId('');
    setAuthClientSecret('');
    setAuthScope('');
    setAuthMethod('client_secret_basic');
    setAuthTlsProfile('__none__');
    setAuthRetry401(true);
    setAuthTokenJsonPath('token');
    setAuthExpiresJsonPath('');
    setAuthBodyJson('{"username":"demo","password":"secret"}');
    setAuthEntraCredential('azure_cli');
    setAuthTenantId('');
    setAuthCertPath('');
    setAuthTokenFilePath('');
    setFormError(null);
    setAuthDialogOpen(true);
  };

  const openEditAuth = (item: AuthProfileView) => {
    setEditingAuth(item);
    setAuthName(item.name);
    setAuthType(item.type);
    setAuthToken('');
    setAuthUsername(item.username ?? '');
    setAuthPassword('');
    setAuthKey('');
    setAuthHeader(item.header ?? '');
    setAuthQueryParam(item.query_param ?? '');
    setAuthPrefix(item.prefix ?? '');
    setAuthTokenUrl(item.token_url ?? '');
    setAuthClientId(item.client_id ?? '');
    setAuthClientSecret('');
    setAuthScope(item.scope ?? '');
    setAuthMethod(item.auth_method ?? 'client_secret_basic');
    setAuthTlsProfile(item.tls_profile ?? '__none__');
    setAuthRetry401(item.retry_on_401 ?? true);
    setAuthTokenJsonPath(item.token_json_path ?? 'token');
    setAuthExpiresJsonPath(item.expires_in_json_path ?? '');
    setAuthBodyJson(item.body ? JSON.stringify(item.body, null, 2) : '');
    setAuthEntraCredential(item.credential ?? 'azure_cli');
    setAuthTenantId(item.tenant_id ?? '');
    setAuthCertPath(item.certificate_path ?? '');
    setAuthTokenFilePath(item.token_file_path ?? '');
    setFormError(null);
    setAuthDialogOpen(true);
  };

  const handleSaveAuth = async (e: React.FormEvent) => {
    e.preventDefault();
    setSaving(true);
    setFormError(null);
    try {
      const payload: Record<string, unknown> = {
        type: authType,
      };
      if (!editingAuth) {
        payload.name = authName.trim();
      }

      const secretVal = (raw: string) =>
        raw.trim() ? raw : editingAuth ? REDACTED : '';

      if (authType === 'bearer') {
        payload.token = secretVal(authToken);
      } else if (authType === 'basic' || authType === 'credentials') {
        payload.username = authUsername.trim();
        payload.password = secretVal(authPassword);
      } else if (authType === 'api_key') {
        payload.key = secretVal(authKey);
        if (authHeader.trim()) payload.header = authHeader.trim();
        if (authQueryParam.trim()) payload.query_param = authQueryParam.trim();
        if (authPrefix.trim()) payload.prefix = authPrefix.trim();
      } else if (authType === 'oauth2_client_credentials') {
        payload.token_url = authTokenUrl.trim();
        payload.client_id = authClientId.trim();
        payload.client_secret = secretVal(authClientSecret);
        if (authScope.trim()) payload.scope = authScope.trim();
        payload.auth_method = authMethod;
        payload.retry_on_401 = authRetry401;
        if (authTlsProfile !== '__none__') payload.tls_profile = authTlsProfile;
      } else if (authType === 'azure_entra') {
        payload.credential = authEntraCredential;
        if (authTenantId.trim()) payload.tenant_id = authTenantId.trim();
        if (authClientId.trim()) payload.client_id = authClientId.trim();
        if (authEntraCredential === 'client_secret') {
          payload.client_secret = secretVal(authClientSecret);
        }
        if (authCertPath.trim()) payload.certificate_path = authCertPath.trim();
        if (authTokenFilePath.trim()) payload.token_file_path = authTokenFilePath.trim();
        if (authScope.trim()) payload.scope = authScope.trim();
      } else if (authType === 'token_endpoint') {
        payload.token_url = authTokenUrl.trim();
        payload.method = 'POST';
        payload.token_json_path = authTokenJsonPath.trim();
        if (authExpiresJsonPath.trim()) {
          payload.expires_in_json_path = authExpiresJsonPath.trim();
        }
        if (authBodyJson.trim()) {
          payload.body = JSON.parse(authBodyJson) as unknown;
        }
        payload.retry_on_401 = authRetry401;
        if (authTlsProfile !== '__none__') payload.tls_profile = authTlsProfile;
      } else if (authType === 'azure_entra') {
        payload.credential = authEntraCredential;
        if (authTenantId.trim()) payload.tenant_id = authTenantId.trim();
        if (authClientId.trim()) payload.client_id = authClientId.trim();
        if (authEntraCredential === 'client_secret') {
          payload.client_secret = secretVal(authClientSecret);
        }
        if (authCertPath.trim()) payload.certificate_path = authCertPath.trim();
        if (authTokenFilePath.trim()) payload.token_file_path = authTokenFilePath.trim();
        if (authScope.trim()) payload.scope = authScope.trim();
      }

      if (editingAuth) {
        await updateProfile(selectedEnv, 'auth', editingAuth.name, payload);
      } else {
        await createProfile(selectedEnv, 'auth', payload);
      }
      setAuthDialogOpen(false);
      await loadAll();
    } catch (err) {
      setFormError(err instanceof Error ? err.message : 'Failed to save auth profile');
    } finally {
      setSaving(false);
    }
  };

  // --- TLS Modal Handlers ---
  const openCreateTls = () => {
    setEditingTls(null);
    setTlsName('');
    setTlsCaPem('');
    setTlsClientCertPem('');
    setTlsClientKeyPem('');
    setTlsDomainName('');
    setTlsInsecure(false);
    setTlsStarttls(false);
    setTlsValidation(null);
    setFormError(null);
    setTlsDialogOpen(true);
  };

  const openEditTls = (item: TlsProfileView) => {
    setEditingTls(item);
    setTlsName(item.name);
    setTlsCaPem(item.ca_cert_pem ?? '');
    setTlsClientCertPem(item.client_cert_pem ?? '');
    setTlsClientKeyPem('');
    setTlsDomainName(item.domain_name ?? '');
    setTlsInsecure(item.insecure_skip_verify ?? false);
    setTlsStarttls(item.starttls ?? false);
    setTlsValidation(
      item.tls_metadata ? { valid: true, metadata: item.tls_metadata } : null,
    );
    setFormError(null);
    setTlsDialogOpen(true);
  };

  const buildTlsPayload = (includeName: boolean): Record<string, unknown> => {
    const payload: Record<string, unknown> = {};
    if (includeName) {
      payload.name = tlsName.trim();
    }
    if (tlsCaPem.trim()) payload.ca_cert_pem = tlsCaPem;
    if (tlsClientCertPem.trim()) payload.client_cert_pem = tlsClientCertPem;
    if (tlsClientKeyPem.trim()) {
      payload.client_key_pem = tlsClientKeyPem;
    } else if (editingTls?.has_secret && !includeName) {
      payload.client_key_pem = REDACTED;
    }
    if (tlsDomainName.trim()) payload.domain_name = tlsDomainName.trim();
    if (tlsInsecure) payload.insecure_skip_verify = true;
    if (tlsStarttls) payload.starttls = true;
    return payload;
  };

  const handleValidateTls = async () => {
    setTlsValidating(true);
    setFormError(null);
    try {
      const payload = buildTlsPayload(false);
      const res = await validateTlsProfile(payload);
      setTlsValidation(res);
    } catch (err) {
      setTlsValidation({
        valid: false,
        error: err instanceof Error ? err.message : 'TLS validation request failed',
      });
    } finally {
      setTlsValidating(false);
    }
  };

  const handleSaveTls = async (e: React.FormEvent) => {
    e.preventDefault();
    setSaving(true);
    setFormError(null);
    try {
      if (editingTls) {
        await updateProfile(
          selectedEnv,
          'tls',
          editingTls.name,
          buildTlsPayload(false),
        );
      } else {
        await createProfile(selectedEnv, 'tls', buildTlsPayload(true));
      }
      setTlsDialogOpen(false);
      await loadAll();
    } catch (err) {
      setFormError(err instanceof Error ? err.message : 'Failed to save TLS profile');
    } finally {
      setSaving(false);
    }
  };

  const availableScopes = React.useMemo(() => {
    const set = new Set<string>(['*']);
    for (const v of variables) {
      set.add(v.scope || '*');
    }
    return Array.from(set).sort((a, b) => {
      if (a === '*') return -1;
      if (b === '*') return 1;
      return a.localeCompare(b);
    });
  }, [variables]);

  const filteredVariables = React.useMemo(() => {
    if (scopeFilter === '__all__') return variables;
    return variables.filter((v) => (v.scope || '*') === scopeFilter);
  }, [variables, scopeFilter]);

  // --- Variable Modal Handlers ---
  const openCreateVariable = () => {
    setEditingVar(null);
    setVarName('');
    setVarScope(scopeFilter === '__all__' ? '*' : scopeFilter);
    setVarType('string');
    setVarSecret(false);
    setVarValueInput('');
    setVarBoolValue(false);
    setVarDescription('');
    setFormError(null);
    setVarDialogOpen(true);
  };

  const openEditVariable = (item: VariableProfileView) => {
    setEditingVar(item);
    setVarName(item.name);
    setVarScope(item.scope || '*');
    setVarType(item.secret ? 'string' : item.value.type);
    setVarSecret(item.secret);
    if (item.secret) {
      setVarValueInput('');
      setVarBoolValue(false);
    } else if (item.value.type === 'bool') {
      setVarBoolValue(item.value.value);
      setVarValueInput(String(item.value.value));
    } else {
      setVarValueInput(String(item.value.value));
      setVarBoolValue(false);
    }
    setVarDescription(item.description ?? '');
    setFormError(null);
    setVarDialogOpen(true);
  };

  const handleSaveVariable = async (e: React.FormEvent) => {
    e.preventDefault();
    setSaving(true);
    setFormError(null);
    try {
      const effectiveType: VariableValueType = varSecret ? 'string' : varType;
      let typedValue: Record<string, unknown>;
      if (effectiveType === 'integer') {
        const parsed = Number.parseInt(varValueInput.trim(), 10);
        if (!Number.isFinite(parsed) || String(parsed) !== varValueInput.trim()) {
          throw new Error(`Invalid integer value '${varValueInput}'`);
        }
        typedValue = { type: 'integer', value: parsed };
      } else if (effectiveType === 'float') {
        const parsed = Number(varValueInput.trim());
        if (!Number.isFinite(parsed) || !varValueInput.trim()) {
          throw new Error(`Invalid float value '${varValueInput}'`);
        }
        typedValue = { type: 'float', value: parsed };
      } else if (effectiveType === 'bool') {
        typedValue = { type: 'bool', value: varBoolValue };
      } else {
        const strVal =
          varSecret && !varValueInput.trim() && editingVar ? REDACTED : varValueInput;
        typedValue = { type: 'string', value: strVal };
      }

      const cleanScope = varScope.trim() || '*';
      const payload: Record<string, unknown> = {
        value: typedValue,
        scope: cleanScope,
        secret: varSecret,
      };
      if (!editingVar) {
        payload.name = varName.trim();
      }
      if (varDescription.trim()) {
        payload.description = varDescription.trim();
      }

      if (editingVar) {
        await updateProfile(
          selectedEnv,
          'variables',
          editingVar.name,
          payload,
          editingVar.scope || '*',
        );
      } else {
        await createProfile(selectedEnv, 'variables', payload);
      }
      setVarDialogOpen(false);
      await loadAll();
    } catch (err) {
      setFormError(err instanceof Error ? err.message : 'Failed to save variable');
    } finally {
      setSaving(false);
    }
  };

  const handleConfirmDelete = async (force: boolean) => {
    if (!deleteTarget) return;
    setDeleting(true);
    setDeleteError(null);
    try {
      await deleteProfile(
        selectedEnv,
        deleteTarget.kind,
        deleteTarget.name,
        force,
        deleteTarget.scope,
      );
      setDeleteTarget(null);
      setDeleteConflictRefs(null);
      await loadAll();
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        setDeleteConflictRefs(err.referencingConnections ?? []);
        setDeleteError(err.message);
      } else {
        setDeleteError(err instanceof Error ? err.message : 'Delete failed');
      }
    } finally {
      setDeleting(false);
    }
  };

  return (
    <div className="space-y-6">
      {/* Header Toolbar */}
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div className="flex flex-wrap items-center gap-3">
          <div className="flex items-center gap-2">
            <span className="text-xs font-medium uppercase tracking-wider text-muted-foreground">
              Environment
            </span>
            <Select value={selectedEnv} onValueChange={setSelectedEnv}>
              <SelectTrigger aria-label="Select environment" className="w-44 h-9">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {environments.map((env) => (
                  <SelectItem key={env.name} value={env.name}>
                    {env.name}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
          <Button
            variant="outline"
            size="sm"
            onClick={() => setNewEnvOpen(true)}
          >
            <Plus className="size-3.5" />
            New Environment
          </Button>
          {selectedEnv !== 'default' && (
            <Button
              variant="outline"
              size="sm"
              disabled={loading}
              onClick={() => {
                setRemoveEnvError(null);
                setRemoveEnv(selectedEnv);
              }}
            >
              <Trash2 className="size-3.5" />
              Delete Environment
            </Button>
          )}
        </div>

        <div className="flex items-center gap-2">
          {activeKind === 'connections' && (
            <Button size="sm" onClick={openCreateConnection}>
              <Plus className="size-3.5" />
              New Connection
            </Button>
          )}
          {activeKind === 'auth' && (
            <Button size="sm" onClick={openCreateAuth}>
              <Plus className="size-3.5" />
              New Auth Profile
            </Button>
          )}
          {activeKind === 'tls' && (
            <Button size="sm" onClick={openCreateTls}>
              <Plus className="size-3.5" />
              New TLS Profile
            </Button>
          )}
          {activeKind === 'variables' && (
            <Button size="sm" onClick={openCreateVariable}>
              <Plus className="size-3.5" />
              New Variable
            </Button>
          )}
        </div>
      </div>

      {loadError && (
        <Alert variant="destructive">
          <AlertTriangle className="size-4" />
          <AlertTitle>Failed to Load Profiles</AlertTitle>
          <AlertDescription>{loadError}</AlertDescription>
        </Alert>
      )}

      <Tabs
        value={activeKind}
        onValueChange={(v) => setActiveKind(v as ProfileKind)}
      >
        <TabsList variant="underline">
          <TabsTrigger value="connections" className="gap-1.5">
            <Network className="size-3.5" />
            Connections ({connections.length})
          </TabsTrigger>
          <TabsTrigger value="auth" className="gap-1.5">
            <KeyRound className="size-3.5" />
            Auth Profiles ({authProfiles.length})
          </TabsTrigger>
          <TabsTrigger value="tls" className="gap-1.5">
            <ShieldCheck className="size-3.5" />
            TLS Profiles ({tlsProfiles.length})
          </TabsTrigger>
          <TabsTrigger value="variables" className="gap-1.5">
            <Braces className="size-3.5" />
            Variables ({variables.length})
          </TabsTrigger>
        </TabsList>

        <TabsContent value="connections">
          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="text-sm font-medium">
                Connections in <Badge variant="secondary">{selectedEnv}</Badge>
              </CardTitle>
            </CardHeader>
            <CardContent>
              {loading ? (
                <p className="text-sm text-muted-foreground py-6 text-center">
                  Loading connections...
                </p>
              ) : connections.length === 0 ? (
                <p className="text-sm text-muted-foreground py-8 text-center">
                  No connection profiles defined in environment "{selectedEnv}".
                </p>
              ) : (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Name</TableHead>
                      <TableHead>Protocol</TableHead>
                      <TableHead>Target</TableHead>
                      <TableHead>Auth / TLS</TableHead>
                      <TableHead>Pool</TableHead>
                      <TableHead className="text-right">Actions</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {connections.map((conn) => {
                      const target =
                        conn.base_url ??
                        conn.endpoint ??
                        conn.url ??
                        (conn.host ? `${conn.host}:${conn.port ?? 5432}` : null) ??
                        conn.brokers?.join(', ') ??
                        conn.nodes?.join(', ') ??
                        conn.endpoints?.join(', ') ??
                        '-';
                      return (
                        <TableRow key={conn.name}>
                          <TableCell className="font-mono font-medium">
                            {conn.name}
                          </TableCell>
                          <TableCell>
                            <Badge variant="outline">{conn.protocol}</Badge>
                          </TableCell>
                          <TableCell className="font-mono text-xs max-w-[260px] truncate">
                            {target}
                          </TableCell>
                          <TableCell className="text-xs space-x-1">
                            {conn.auth_profile && (
                              <Badge variant="secondary">auth: {conn.auth_profile}</Badge>
                            )}
                            {conn.tls_profile && (
                              <Badge variant="secondary">tls: {conn.tls_profile}</Badge>
                            )}
                            {!conn.auth_profile && !conn.tls_profile && (
                              <span className="text-muted-foreground">-</span>
                            )}
                          </TableCell>
                          <TableCell className="text-xs font-mono">
                            {conn.pool?.max_connections
                              ? `max=${conn.pool.max_connections}`
                              : conn.pool?.channels
                                ? `ch=${conn.pool.channels}`
                                : 'default'}
                          </TableCell>
                          <TableCell className="text-right space-x-1">
                            <Button
                              variant="ghost"
                              size="icon"
                              aria-label={`Edit connection ${conn.name}`}
                              onClick={() => openEditConnection(conn)}
                            >
                              <Pencil className="size-3.5" />
                            </Button>
                            <Button
                              variant="ghost"
                              size="icon"
                              aria-label={`Delete connection ${conn.name}`}
                              onClick={() => {
                                setDeleteTarget({ kind: 'connections', name: conn.name });
                                setDeleteConflictRefs(null);
                                setDeleteError(null);
                              }}
                            >
                              <Trash2 className="size-3.5 text-destructive" />
                            </Button>
                          </TableCell>
                        </TableRow>
                      );
                    })}
                  </TableBody>
                </Table>
              )}
            </CardContent>
          </Card>
        </TabsContent>

        <TabsContent value="auth">
          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="text-sm font-medium">
                Auth Profiles in <Badge variant="secondary">{selectedEnv}</Badge>
              </CardTitle>
            </CardHeader>
            <CardContent>
              {authProfiles.length === 0 ? (
                <p className="text-sm text-muted-foreground py-8 text-center">
                  No auth profiles defined in environment "{selectedEnv}".
                </p>
              ) : (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Name</TableHead>
                      <TableHead>Type</TableHead>
                      <TableHead>Details</TableHead>
                      <TableHead>Secret Status</TableHead>
                      <TableHead className="text-right">Actions</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {authProfiles.map((auth) => (
                      <TableRow key={auth.name}>
                        <TableCell className="font-mono font-medium">
                          {auth.name}
                        </TableCell>
                        <TableCell>
                          <Badge variant="outline">{auth.type}</Badge>
                        </TableCell>
                        <TableCell className="font-mono text-xs max-w-[260px] truncate">
                          {auth.token_url ??
                            auth.username ??
                            auth.header ??
                            auth.query_param ??
                            'token'}
                        </TableCell>
                        <TableCell>
                          {auth.has_secret ? (
                            <Badge variant="secondary" className="gap-1 font-mono text-ui-11">
                              <Lock className="size-3" />
                              [REDACTED]
                            </Badge>
                          ) : (
                            <span className="text-xs text-muted-foreground">None</span>
                          )}
                        </TableCell>
                        <TableCell className="text-right space-x-1">
                          <Button
                            variant="ghost"
                            size="icon"
                            aria-label={`Edit auth ${auth.name}`}
                            onClick={() => openEditAuth(auth)}
                          >
                            <Pencil className="size-3.5" />
                          </Button>
                          <Button
                            variant="ghost"
                            size="icon"
                            aria-label={`Delete auth ${auth.name}`}
                            onClick={() => {
                              setDeleteTarget({ kind: 'auth', name: auth.name });
                              setDeleteConflictRefs(null);
                              setDeleteError(null);
                            }}
                          >
                            <Trash2 className="size-3.5 text-destructive" />
                          </Button>
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              )}
            </CardContent>
          </Card>
        </TabsContent>

        <TabsContent value="tls">
          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="text-sm font-medium">
                TLS Profiles in <Badge variant="secondary">{selectedEnv}</Badge>
              </CardTitle>
            </CardHeader>
            <CardContent>
              {tlsProfiles.length === 0 ? (
                <p className="text-sm text-muted-foreground py-8 text-center">
                  No TLS profiles defined in environment "{selectedEnv}".
                </p>
              ) : (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Name</TableHead>
                      <TableHead>Subject</TableHead>
                      <TableHead>Expires</TableHead>
                      <TableHead>Status</TableHead>
                      <TableHead className="text-right">Actions</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {tlsProfiles.map((tls) => {
                      const meta = tls.tls_metadata;
                      const isExpired = Boolean(meta?.expired || meta?.client_expired);
                      return (
                        <TableRow key={tls.name}>
                          <TableCell className="font-mono font-medium">
                            {tls.name}
                          </TableCell>
                          <TableCell className="font-mono text-xs max-w-[260px] truncate">
                            {meta?.client_subject ?? meta?.subject ?? tls.domain_name ?? '-'}
                          </TableCell>
                          <TableCell className="font-mono text-xs">
                            {meta?.client_not_after ?? meta?.not_after ?? '-'}
                          </TableCell>
                          <TableCell>
                            {isExpired ? (
                              <Badge variant="destructive">Expired</Badge>
                            ) : tls.insecure_skip_verify ? (
                              <Badge variant="warning">Insecure Skip Verify</Badge>
                            ) : (
                              <Badge variant="success">Valid</Badge>
                            )}
                          </TableCell>
                          <TableCell className="text-right space-x-1">
                            <Button
                              variant="ghost"
                              size="icon"
                              aria-label={`Edit TLS ${tls.name}`}
                              onClick={() => openEditTls(tls)}
                            >
                              <Pencil className="size-3.5" />
                            </Button>
                            <Button
                              variant="ghost"
                              size="icon"
                              aria-label={`Delete TLS ${tls.name}`}
                              onClick={() => {
                                setDeleteTarget({ kind: 'tls', name: tls.name });
                                setDeleteConflictRefs(null);
                                setDeleteError(null);
                              }}
                            >
                              <Trash2 className="size-3.5 text-destructive" />
                            </Button>
                          </TableCell>
                        </TableRow>
                      );
                    })}
                  </TableBody>
                </Table>
              )}
            </CardContent>
          </Card>
        </TabsContent>

        <TabsContent value="variables">
          <Card>
            <CardHeader className="pb-3 flex flex-row flex-wrap items-center justify-between gap-3">
              <CardTitle className="text-sm font-medium">
                Global Variables in <Badge variant="secondary">{selectedEnv}</Badge>
              </CardTitle>
              <div className="flex items-center gap-2">
                <span className="text-xs text-muted-foreground">Scope filter</span>
                <Select value={scopeFilter} onValueChange={setScopeFilter}>
                  <SelectTrigger aria-label="Filter variable scope" className="w-48 h-8 text-xs">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="__all__">All scopes</SelectItem>
                    {availableScopes.map((sc) => (
                      <SelectItem key={sc} value={sc}>
                        {sc === '*' ? '* (Global)' : sc}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
            </CardHeader>
            <CardContent>
              {filteredVariables.length === 0 ? (
                <p className="text-sm text-muted-foreground py-8 text-center">
                  No global variables defined in environment "{selectedEnv}".
                </p>
              ) : (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Name</TableHead>
                      <TableHead>Scope</TableHead>
                      <TableHead>Type</TableHead>
                      <TableHead>Value</TableHead>
                      <TableHead>Description</TableHead>
                      <TableHead>Version</TableHead>
                      <TableHead className="text-right">Actions</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {filteredVariables.map((item) => (
                      <TableRow key={`${item.scope}:${item.name}`}>
                        <TableCell className="font-mono font-medium">
                          {item.name}
                        </TableCell>
                        <TableCell>
                          <Badge
                            variant={item.scope === '*' ? 'secondary' : 'outline'}
                            className="font-mono text-ui-11"
                          >
                            {item.scope}
                          </Badge>
                        </TableCell>
                        <TableCell>
                          <Badge variant="outline">{item.value.type}</Badge>
                        </TableCell>
                        <TableCell className="font-mono text-xs max-w-[260px] truncate">
                          {item.secret ? (
                            <Badge variant="secondary" className="gap-1 font-mono text-ui-11">
                              <Lock className="size-3" />
                              [REDACTED]
                            </Badge>
                          ) : (
                            String(item.value.value)
                          )}
                        </TableCell>
                        <TableCell className="text-xs text-muted-foreground max-w-[220px] truncate">
                          {item.description ?? '-'}
                        </TableCell>
                        <TableCell className="text-xs tabular-nums">
                          v{item.version}
                        </TableCell>
                        <TableCell className="text-right space-x-1">
                          <Button
                            variant="ghost"
                            size="icon"
                            aria-label={`Edit variable ${item.name} (${item.scope})`}
                            onClick={() => openEditVariable(item)}
                          >
                            <Pencil className="size-3.5" />
                          </Button>
                          <Button
                            variant="ghost"
                            size="icon"
                            aria-label={`Delete variable ${item.name} (${item.scope})`}
                            onClick={() => {
                              setDeleteTarget({
                                kind: 'variables',
                                name: item.name,
                                scope: item.scope,
                              });
                              setDeleteConflictRefs(null);
                              setDeleteError(null);
                            }}
                          >
                            <Trash2 className="size-3.5 text-destructive" />
                          </Button>
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              )}
            </CardContent>
          </Card>
        </TabsContent>
      </Tabs>

      <Dialog open={removeEnv !== null} onOpenChange={(open) => {
        if (!open && !removingEnv) setRemoveEnv(null);
      }}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Delete environment {removeEnv}?</DialogTitle>
            <DialogDescription>
              Remove its connections, auth profiles, TLS profiles, and variables first.
            </DialogDescription>
          </DialogHeader>
          {removeEnvError && <p role="alert" className="text-sm text-destructive">{removeEnvError}</p>}
          <DialogFooter>
            <Button variant="outline" onClick={() => setRemoveEnv(null)} disabled={removingEnv}>Cancel</Button>
            <Button variant="destructive" onClick={() => void handleRemoveEnvironment()} disabled={removingEnv}>
              {removingEnv ? 'Deleting…' : 'Delete environment'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* New Environment Dialog */}
      <Dialog open={newEnvOpen} onOpenChange={setNewEnvOpen}>
        <DialogContent className="max-w-sm">
          <DialogHeader>
            <DialogTitle>New Environment Namespace</DialogTitle>
            <DialogDescription>
              Create a namespace such as dev, stage, qa, or prod.
            </DialogDescription>
          </DialogHeader>
          <form onSubmit={handleAddEnvironment} className="space-y-4">
            <Input
              aria-label="Environment name"
              placeholder="e.g. stage"
              pattern="[A-Za-z0-9._\-]+"
              maxLength={128}
              value={newEnvName}
              onChange={(e) => setNewEnvName(e.target.value)}
              required
            />
            <DialogFooter>
              <Button type="button" variant="outline" onClick={() => setNewEnvOpen(false)}>
                Cancel
              </Button>
              <Button type="submit">Create</Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>

      {/* Connection Create/Edit Dialog */}
      <Dialog open={connDialogOpen} onOpenChange={setConnDialogOpen}>
        <DialogContent className="max-w-lg max-h-[88vh] overflow-y-auto">
          <DialogHeader>
            <DialogTitle>
              {editingConn ? `Edit Connection: ${editingConn.name}` : 'New Connection Profile'}
            </DialogTitle>
            <DialogDescription>
              Environment: <span className="font-mono">{selectedEnv}</span>
            </DialogDescription>
          </DialogHeader>
          <form onSubmit={handleSaveConnection} className="space-y-3">
            <div className="grid grid-cols-2 gap-3">
              <div className="space-y-1">
                <label className="text-xs font-medium">Name</label>
                <Input
                  aria-label="Connection name"
                  value={connName}
                  onChange={(e) => setConnName(e.target.value)}
                  disabled={Boolean(editingConn)}
                  placeholder="orders_api"
                  required
                />
              </div>
              <div className="space-y-1">
                <label className="text-xs font-medium">Protocol</label>
                <Select
                  value={connProtocol}
                  onValueChange={(v) => setConnProtocol(v as ConnectionProtocol)}
                  disabled={Boolean(editingConn)}
                >
                  <SelectTrigger aria-label="Connection protocol">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="http">http</SelectItem>
                    <SelectItem value="grpc">grpc</SelectItem>
                    <SelectItem value="postgres">postgres</SelectItem>
                    <SelectItem value="ldap">ldap</SelectItem>
                    <SelectItem value="kafka">kafka</SelectItem>
                    <SelectItem value="eventhub">eventhub</SelectItem>
                    <SelectItem value="cassandra">cassandra</SelectItem>
                    <SelectItem value="arrow_flight">arrow_flight</SelectItem>
                    <SelectItem value="cosmos">cosmos</SelectItem>
                    <SelectItem value="solr">solr</SelectItem>
                  </SelectContent>
                </Select>
              </div>
            </div>

            {connProtocol === 'http' && (
              <div className="space-y-2">
                <div className="space-y-1">
                  <label className="text-xs font-medium">Base URL</label>
                  <Input
                    aria-label="Base URL"
                    value={connBaseUrl}
                    onChange={(e) => setConnBaseUrl(e.target.value)}
                    placeholder="https://api.dev.internal:8443"
                    required
                  />
                </div>
                <div className="space-y-1">
                  <label className="text-xs font-medium">Default Headers (JSON)</label>
                  <textarea
                    className="w-full min-h-16 rounded-md border border-input bg-background px-3 py-2 text-xs font-mono"
                    value={connHeadersJson}
                    onChange={(e) => setConnHeadersJson(e.target.value)}
                    placeholder='{"X-Client": "atlasuri"}'
                  />
                </div>
              </div>
            )}

            {(connProtocol === 'grpc' || connProtocol === 'arrow_flight' || connProtocol === 'ldap') && (
              <div className="space-y-2">
                <div className="space-y-1">
                  <label className="text-xs font-medium">Endpoint</label>
                  <Input
                    value={connEndpoint}
                    onChange={(e) => setConnEndpoint(e.target.value)}
                    placeholder={
                      connProtocol === 'grpc'
                        ? 'https://127.0.0.1:9001'
                        : connProtocol === 'arrow_flight'
                          ? 'http://127.0.0.1:31337'
                          : 'ldap://127.0.0.1:10389'
                    }
                    required
                  />
                </div>
                {connProtocol === 'grpc' && (
                  <div className="space-y-1">
                    <label className="text-xs font-medium">Proto Path(s)</label>
                    <Input
                      value={connProto}
                      onChange={(e) => setConnProto(e.target.value)}
                      placeholder="protos/service.proto"
                    />
                  </div>
                )}
                {connProtocol === 'ldap' && (
                  <div className="grid grid-cols-2 gap-2">
                    <Input
                      placeholder="Bind DN"
                      value={connBindDn}
                      onChange={(e) => setConnBindDn(e.target.value)}
                    />
                    <Input
                      placeholder="Base DN"
                      value={connBaseDn}
                      onChange={(e) => setConnBaseDn(e.target.value)}
                    />
                  </div>
                )}
              </div>
            )}

            {connProtocol === 'cosmos' && (
              <div className="space-y-2">
                <div className="space-y-1">
                  <label className="text-xs font-medium">Endpoint</label>
                  <Input
                    value={connEndpoint}
                    onChange={(e) => setConnEndpoint(e.target.value)}
                    placeholder="https://<account>.documents.azure.com:443/"
                  />
                </div>
                <div className="space-y-1">
                  <label className="text-xs font-medium">Connection String (optional)</label>
                  <Input
                    type="password"
                    value={connConnectionString}
                    onChange={(e) => setConnConnectionString(e.target.value)}
                    placeholder={
                      editingConn?.connection_string
                        ? 'Leave blank to keep existing connection string'
                        : 'env://ATLASURI_COSMOS_CONN_STRING'
                    }
                  />
                </div>
                <div className="grid grid-cols-3 gap-2">
                  <Input
                    placeholder="Database"
                    value={connDatabase}
                    onChange={(e) => setConnDatabase(e.target.value)}
                  />
                  <Input
                    placeholder="Container"
                    value={connContainer}
                    onChange={(e) => setConnContainer(e.target.value)}
                  />
                  <Input
                    placeholder="Region (Central US)"
                    value={connRegion}
                    onChange={(e) => setConnRegion(e.target.value)}
                  />
                </div>
              </div>
            )}

            {connProtocol === 'solr' && (
              <div className="space-y-2">
                <div className="space-y-1">
                  <label className="text-xs font-medium">Base URL (single node)</label>
                  <Input
                    aria-label="Solr Base URL"
                    value={connBaseUrl}
                    onChange={(e) => setConnBaseUrl(e.target.value)}
                    placeholder="http://127.0.0.1:8983/solr"
                  />
                </div>
                <div className="space-y-1">
                  <label className="text-xs font-medium">
                    Endpoints (comma or newline separated for multi-node / SolrCloud)
                  </label>
                  <textarea
                    aria-label="Solr Endpoints"
                    className="w-full min-h-14 rounded-md border border-input bg-background px-3 py-2 text-xs font-mono"
                    value={connEndpoints}
                    onChange={(e) => setConnEndpoints(e.target.value)}
                    placeholder="http://solr-1:8983/solr, http://solr-2:8983/solr"
                  />
                </div>
                <div className="space-y-1">
                  <label className="text-xs font-medium">Default Collection / Core</label>
                  <Input
                    aria-label="Solr Collection"
                    value={connCollection}
                    onChange={(e) => setConnCollection(e.target.value)}
                    placeholder="products"
                  />
                </div>
                <div className="space-y-1">
                  <label className="text-xs font-medium">Default Headers (JSON)</label>
                  <textarea
                    className="w-full min-h-14 rounded-md border border-input bg-background px-3 py-2 text-xs font-mono"
                    value={connHeadersJson}
                    onChange={(e) => setConnHeadersJson(e.target.value)}
                    placeholder='{"X-Client": "atlasuri"}'
                  />
                </div>
              </div>
            )}

            {connProtocol === 'postgres' && (
              <div className="space-y-2">
                <Input
                  placeholder="Postgres URL (or leave blank to use host/port/db)"
                  value={connUrl}
                  onChange={(e) => setConnUrl(e.target.value)}
                />
                <div className="grid grid-cols-3 gap-2">
                  <Input
                    placeholder="Host"
                    value={connHost}
                    onChange={(e) => setConnHost(e.target.value)}
                  />
                  <Input
                    placeholder="Port (5432)"
                    value={connPort}
                    onChange={(e) => setConnPort(e.target.value)}
                  />
                  <Input
                    placeholder="Database"
                    value={connDatabase}
                    onChange={(e) => setConnDatabase(e.target.value)}
                  />
                </div>
              </div>
            )}

            {connProtocol === 'kafka' && (
              <div className="grid grid-cols-2 gap-2">
                <Input
                  placeholder="Brokers (comma-separated)"
                  value={connBrokers}
                  onChange={(e) => setConnBrokers(e.target.value)}
                  required
                />
                <Input
                  placeholder="Default Topic"
                  value={connTopic}
                  onChange={(e) => setConnTopic(e.target.value)}
                />
              </div>
            )}

            {(connProtocol === 'kafka' || connProtocol === 'eventhub') && (
              <label className="block space-y-1 text-xs font-medium">
                {connProtocol === 'kafka' ? 'Kafka security (JSON)' : 'Event Hubs namespace and credentials (JSON)'}
                <textarea className="block w-full rounded-md border bg-background p-2 font-mono" rows={5}
                  value={kafkaSettings} onChange={(e) => setKafkaSettings(e.target.value)}
                  placeholder={connProtocol === 'kafka' ? '{"security_protocol":"SSL"}' : '{"namespace":"orders","connection_string":"env://EVENT_HUB_SAS"}'} />
                Use env:// references for secrets.
              </label>
            )}

            {connProtocol === 'cassandra' && (
              <div className="grid grid-cols-2 gap-2">
                <Input
                  placeholder="Nodes (comma-separated)"
                  value={connNodes}
                  onChange={(e) => setConnNodes(e.target.value)}
                  required
                />
                <Input
                  placeholder="Default Keyspace"
                  value={connKeyspace}
                  onChange={(e) => setConnKeyspace(e.target.value)}
                />
              </div>
            )}

            <div className="grid grid-cols-2 gap-3">
              <div className="space-y-1">
                <label className="text-xs font-medium">Auth Profile</label>
                <Select value={connAuthProfile} onValueChange={setConnAuthProfile}>
                  <SelectTrigger aria-label="Connection auth profile">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="__none__">None</SelectItem>
                    {defaultAuthNames.map((n) => (
                      <SelectItem key={n} value={n}>
                        {n}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
              <div className="space-y-1">
                <label className="text-xs font-medium">TLS Profile</label>
                <Select value={connTlsProfile} onValueChange={setConnTlsProfile}>
                  <SelectTrigger aria-label="Connection TLS profile">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="__none__">None</SelectItem>
                    {defaultTlsNames.map((n) => (
                      <SelectItem key={n} value={n}>
                        {n}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
            </div>

            <div className="grid grid-cols-3 gap-2">
              <Input
                type="number"
                min={1}
                placeholder="Pool max_connections"
                value={connMaxConns}
                onChange={(e) => setConnMaxConns(e.target.value)}
              />
              <Input
                placeholder="Acquire timeout (5s)"
                value={connAcquireTimeout}
                onChange={(e) => setConnAcquireTimeout(e.target.value)}
              />
              <Input
                placeholder="Timeout (10s)"
                value={connTimeout}
                onChange={(e) => setConnTimeout(e.target.value)}
              />
            </div>

            {connProtocol === 'http' && (
              <div className="space-y-1">
                <label className="text-xs font-medium">Cookie Mode</label>
                <Select
                  value={connCookieMode}
                  onValueChange={(v) => setConnCookieMode(v as 'per_vu' | 'none')}
                >
                  <SelectTrigger>
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="per_vu">per_vu (isolated)</SelectItem>
                    <SelectItem value="none">none (shared pool)</SelectItem>
                  </SelectContent>
                </Select>
              </div>
            )}

            {(connProtocol === 'grpc' || connProtocol === 'arrow_flight') && (
              <Input
                type="number"
                min={1}
                placeholder={connProtocol === 'arrow_flight' ? 'Flight gRPC channels (1)' : 'gRPC channels (1)'}
                value={connChannels}
                onChange={(e) => setConnChannels(e.target.value)}
              />
            )}

            {formError && (
              <Alert variant="destructive">
                <AlertDescription>{formError}</AlertDescription>
              </Alert>
            )}

            <DialogFooter>
              <Button type="button" variant="outline" onClick={() => setConnDialogOpen(false)}>
                Cancel
              </Button>
              <Button type="submit" disabled={saving}>
                {saving ? 'Saving...' : editingConn ? 'Update' : 'Create'}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>

      {/* Auth Create/Edit Dialog */}
      <Dialog open={authDialogOpen} onOpenChange={setAuthDialogOpen}>
        <DialogContent className="max-w-lg max-h-[88vh] overflow-y-auto">
          <DialogHeader>
            <DialogTitle>
              {editingAuth ? `Edit Auth Profile: ${editingAuth.name}` : 'New Auth Profile'}
            </DialogTitle>
            <DialogDescription>
              Secrets are encrypted at rest with AES-256-GCM.
            </DialogDescription>
          </DialogHeader>
          <form onSubmit={handleSaveAuth} className="space-y-3">
            <div className="grid grid-cols-2 gap-3">
              <Input
                aria-label="Auth profile name"
                placeholder="orders_oauth"
                value={authName}
                onChange={(e) => setAuthName(e.target.value)}
                disabled={Boolean(editingAuth)}
                required
              />
              <Select
                value={authType}
                onValueChange={(v) => setAuthType(v as AuthProfileType)}
                disabled={Boolean(editingAuth)}
              >
                <SelectTrigger aria-label="Auth type">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="bearer">bearer</SelectItem>
                  <SelectItem value="basic">basic</SelectItem>
                  <SelectItem value="api_key">api_key</SelectItem>
                  <SelectItem value="credentials">credentials</SelectItem>
                  <SelectItem value="oauth2_client_credentials">
                    oauth2_client_credentials
                  </SelectItem>
                  <SelectItem value="token_endpoint">token_endpoint</SelectItem>
                  <SelectItem value="azure_entra">azure_entra</SelectItem>
                </SelectContent>
              </Select>
            </div>

            {authType === 'bearer' && (
              <Input
                type="password"
                placeholder={
                  editingAuth ? 'Leave blank to keep existing token' : 'Token or env://VAR'
                }
                value={authToken}
                onChange={(e) => setAuthToken(e.target.value)}
                required={!editingAuth}
              />
            )}

            {(authType === 'basic' || authType === 'credentials') && (
              <div className="grid grid-cols-2 gap-2">
                <Input
                  placeholder="Username"
                  value={authUsername}
                  onChange={(e) => setAuthUsername(e.target.value)}
                  required
                />
                <Input
                  type="password"
                  placeholder={
                    editingAuth ? 'Leave blank to keep existing password' : 'Password or env://VAR'
                  }
                  value={authPassword}
                  onChange={(e) => setAuthPassword(e.target.value)}
                  required={!editingAuth}
                />
              </div>
            )}

            {authType === 'api_key' && (
              <div className="space-y-2">
                <Input
                  type="password"
                  placeholder={editingAuth ? 'Leave blank to keep existing key' : 'API Key'}
                  value={authKey}
                  onChange={(e) => setAuthKey(e.target.value)}
                  required={!editingAuth}
                />
                <div className="grid grid-cols-3 gap-2">
                  <Input
                    placeholder="Header (X-API-Key)"
                    value={authHeader}
                    onChange={(e) => setAuthHeader(e.target.value)}
                  />
                  <Input
                    placeholder="Query Param"
                    value={authQueryParam}
                    onChange={(e) => setAuthQueryParam(e.target.value)}
                  />
                  <Input
                    placeholder="Prefix"
                    value={authPrefix}
                    onChange={(e) => setAuthPrefix(e.target.value)}
                  />
                </div>
              </div>
            )}

            {authType === 'oauth2_client_credentials' && (
              <div className="space-y-2">
                <Input
                  placeholder="Token URL"
                  value={authTokenUrl}
                  onChange={(e) => setAuthTokenUrl(e.target.value)}
                  required
                />
                <div className="grid grid-cols-2 gap-2">
                  <Input
                    placeholder="Client ID"
                    value={authClientId}
                    onChange={(e) => setAuthClientId(e.target.value)}
                    required
                  />
                  <Input
                    type="password"
                    placeholder={
                      editingAuth ? 'Leave blank to keep existing secret' : 'Client Secret'
                    }
                    value={authClientSecret}
                    onChange={(e) => setAuthClientSecret(e.target.value)}
                    required={!editingAuth}
                  />
                </div>
                <div className="grid grid-cols-2 gap-2">
                  <Input
                    placeholder="Scope (optional)"
                    value={authScope}
                    onChange={(e) => setAuthScope(e.target.value)}
                  />
                  <Select
                    value={authMethod}
                    onValueChange={(v) =>
                      setAuthMethod(v as 'client_secret_basic' | 'client_secret_post')
                    }
                  >
                    <SelectTrigger>
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="client_secret_basic">client_secret_basic</SelectItem>
                      <SelectItem value="client_secret_post">client_secret_post</SelectItem>
                    </SelectContent>
                  </Select>
                </div>
              </div>
            )}

            {authType === 'token_endpoint' && (
              <div className="space-y-2">
                <Input
                  placeholder="Token URL"
                  value={authTokenUrl}
                  onChange={(e) => setAuthTokenUrl(e.target.value)}
                  required
                />
                <div className="grid grid-cols-2 gap-2">
                  <Input
                    placeholder="Token JSON path (e.g. data.jwt)"
                    value={authTokenJsonPath}
                    onChange={(e) => setAuthTokenJsonPath(e.target.value)}
                    required
                  />
                  <Input
                    placeholder="Expires-in JSON path (optional)"
                    value={authExpiresJsonPath}
                    onChange={(e) => setAuthExpiresJsonPath(e.target.value)}
                  />
                </div>
                <textarea
                  className="w-full min-h-20 rounded-md border border-input bg-background px-3 py-2 text-xs font-mono"
                  placeholder='{"username":"svc","password":"env://SVC_PASS"}'
                  value={authBodyJson}
                  onChange={(e) => setAuthBodyJson(e.target.value)}
                />
              </div>
            )}

            {authType === 'azure_entra' && (
              <div className="space-y-2">
                <Select value={authEntraCredential} onValueChange={setAuthEntraCredential}>
                  <SelectTrigger>
                    <SelectValue placeholder="Credential type" />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="azure_cli">azure_cli</SelectItem>
                    <SelectItem value="developer_tools">developer_tools</SelectItem>
                    <SelectItem value="managed_identity">managed_identity</SelectItem>
                    <SelectItem value="workload_identity">workload_identity</SelectItem>
                    <SelectItem value="client_secret">client_secret</SelectItem>
                    <SelectItem value="client_certificate">client_certificate</SelectItem>
                  </SelectContent>
                </Select>
                <div className="grid grid-cols-2 gap-2">
                  <Input
                    placeholder="Tenant ID (optional)"
                    value={authTenantId}
                    onChange={(e) => setAuthTenantId(e.target.value)}
                  />
                  <Input
                    placeholder="Client ID (optional)"
                    value={authClientId}
                    onChange={(e) => setAuthClientId(e.target.value)}
                  />
                </div>
                {authEntraCredential === 'client_secret' && (
                  <Input
                    type="password"
                    placeholder={
                      editingAuth ? 'Leave blank to keep existing client secret' : 'env://AZURE_CLIENT_SECRET'
                    }
                    value={authClientSecret}
                    onChange={(e) => setAuthClientSecret(e.target.value)}
                  />
                )}
                {authEntraCredential === 'client_certificate' && (
                  <Input
                    placeholder="Certificate path (.pem/.pfx)"
                    value={authCertPath}
                    onChange={(e) => setAuthCertPath(e.target.value)}
                  />
                )}
                {authEntraCredential === 'workload_identity' && (
                  <Input
                    placeholder="Federated token file path"
                    value={authTokenFilePath}
                    onChange={(e) => setAuthTokenFilePath(e.target.value)}
                  />
                )}
                <Input
                  placeholder="Scope (default: https://cosmos.azure.com/.default)"
                  value={authScope}
                  onChange={(e) => setAuthScope(e.target.value)}
                />
              </div>
            )}

            {(authType === 'oauth2_client_credentials' || authType === 'token_endpoint') && (
              <div className="grid grid-cols-2 gap-3 items-center">
                <Select value={authTlsProfile} onValueChange={setAuthTlsProfile}>
                  <SelectTrigger>
                    <SelectValue placeholder="TLS Profile (optional)" />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="__none__">No TLS profile</SelectItem>
                    {defaultTlsNames.map((n) => (
                      <SelectItem key={n} value={n}>
                        {n}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
                <label className="flex items-center gap-2 text-xs cursor-pointer">
                  <Switch checked={authRetry401} onCheckedChange={setAuthRetry401} />
                  Retry once on 401
                </label>
              </div>
            )}

            {formError && (
              <Alert variant="destructive">
                <AlertDescription>{formError}</AlertDescription>
              </Alert>
            )}

            <DialogFooter>
              <Button type="button" variant="outline" onClick={() => setAuthDialogOpen(false)}>
                Cancel
              </Button>
              <Button type="submit" disabled={saving}>
                {saving ? 'Saving...' : editingAuth ? 'Update' : 'Create'}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>

      {/* TLS Create/Edit Dialog */}
      <Dialog open={tlsDialogOpen} onOpenChange={setTlsDialogOpen}>
        <DialogContent className="max-w-xl max-h-[88vh] overflow-y-auto">
          <DialogHeader>
            <DialogTitle>
              {editingTls ? `Edit TLS Profile: ${editingTls.name}` : 'New TLS Profile'}
            </DialogTitle>
            <DialogDescription>
              Paste PEM certificates or upload .pem/.crt/.key files and run cryptographic validation.
            </DialogDescription>
          </DialogHeader>
          <form onSubmit={handleSaveTls} className="space-y-3">
            <div className="grid grid-cols-2 gap-3">
              <Input
                aria-label="TLS profile name"
                placeholder="internal_mtls"
                value={tlsName}
                onChange={(e) => setTlsName(e.target.value)}
                disabled={Boolean(editingTls)}
                required
              />
              <Input
                placeholder="SNI Domain Name (optional)"
                value={tlsDomainName}
                onChange={(e) => setTlsDomainName(e.target.value)}
              />
            </div>

            <div className="space-y-1">
              <div className="flex items-center justify-between">
                <label className="text-xs font-medium">CA Certificate (PEM)</label>
                <label className="inline-flex items-center gap-1 text-xs text-primary cursor-pointer">
                  <Upload className="size-3" />
                  Upload
                  <input
                    type="file"
                    accept=".pem,.crt,.cer"
                    className="hidden"
                    onChange={(e) => {
                      const f = e.target.files?.[0];
                      if (f) readFileAsText(f, setTlsCaPem);
                    }}
                  />
                </label>
              </div>
              <textarea
                aria-label="CA Certificate PEM"
                className="w-full min-h-20 rounded-md border border-input bg-background px-3 py-2 text-xs font-mono"
                placeholder="-----BEGIN CERTIFICATE-----"
                value={tlsCaPem}
                onChange={(e) => setTlsCaPem(e.target.value)}
              />
            </div>

            <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
              <div className="space-y-1">
                <div className="flex items-center justify-between">
                  <label className="text-xs font-medium">Client Cert (PEM)</label>
                  <label className="inline-flex items-center gap-1 text-xs text-primary cursor-pointer">
                    <Upload className="size-3" />
                    Upload
                    <input
                      type="file"
                      accept=".pem,.crt,.cer"
                      className="hidden"
                      onChange={(e) => {
                        const f = e.target.files?.[0];
                        if (f) readFileAsText(f, setTlsClientCertPem);
                      }}
                    />
                  </label>
                </div>
                <textarea
                  aria-label="Client Certificate PEM"
                  className="w-full min-h-20 rounded-md border border-input bg-background px-3 py-2 text-xs font-mono"
                  placeholder="-----BEGIN CERTIFICATE-----"
                  value={tlsClientCertPem}
                  onChange={(e) => setTlsClientCertPem(e.target.value)}
                />
              </div>

              <div className="space-y-1">
                <div className="flex items-center justify-between">
                  <label className="text-xs font-medium">Client Private Key (PEM)</label>
                  <label className="inline-flex items-center gap-1 text-xs text-primary cursor-pointer">
                    <Upload className="size-3" />
                    Upload
                    <input
                      type="file"
                      accept=".pem,.key"
                      className="hidden"
                      onChange={(e) => {
                        const f = e.target.files?.[0];
                        if (f) readFileAsText(f, setTlsClientKeyPem);
                      }}
                    />
                  </label>
                </div>
                <textarea
                  aria-label="Client Private Key PEM"
                  className="w-full min-h-20 rounded-md border border-input bg-background px-3 py-2 text-xs font-mono"
                  placeholder={
                    editingTls?.has_secret
                      ? 'Leave blank to keep existing private key'
                      : '-----BEGIN PRIVATE KEY-----'
                  }
                  value={tlsClientKeyPem}
                  onChange={(e) => setTlsClientKeyPem(e.target.value)}
                />
              </div>
            </div>

            <div className="flex flex-wrap items-center gap-6">
              <label className="flex items-center gap-2 text-xs cursor-pointer">
                <Switch checked={tlsInsecure} onCheckedChange={setTlsInsecure} />
                Insecure Skip Verify
              </label>
              <label className="flex items-center gap-2 text-xs cursor-pointer">
                <Switch checked={tlsStarttls} onCheckedChange={setTlsStarttls} />
                LDAP StartTLS
              </label>
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={() => void handleValidateTls()}
                disabled={tlsValidating}
              >
                <ShieldCheck className="size-3.5" />
                {tlsValidating ? 'Validating...' : 'Validate TLS'}
              </Button>
            </div>

            {tlsValidation && (
              <Alert variant={tlsValidation.valid ? 'default' : 'destructive'}>
                {tlsValidation.valid ? (
                  <CheckCircle2 className="size-4 text-emerald-500" />
                ) : (
                  <AlertTriangle className="size-4" />
                )}
                <AlertTitle>
                  {tlsValidation.valid ? 'TLS Profile Valid' : 'TLS Validation Failed'}
                </AlertTitle>
                <AlertDescription className="text-xs space-y-1">
                  {tlsValidation.valid && tlsValidation.metadata ? (
                    <>
                      <div>
                        Subject: <span className="font-mono">{tlsValidation.metadata.subject ?? '-'}</span>
                      </div>
                      {tlsValidation.metadata.client_subject && (
                        <div>
                          Client Cert:{' '}
                          <span className="font-mono">{tlsValidation.metadata.client_subject}</span>
                        </div>
                      )}
                      <div>
                        Expires:{' '}
                        <span className="font-mono">
                          {tlsValidation.metadata.client_not_after ??
                            tlsValidation.metadata.not_after ??
                            '-'}
                        </span>
                      </div>
                      {tlsValidation.metadata.warnings?.map((w) => (
                        <div key={w} className="text-amber-500">
                          Warning: {w}
                        </div>
                      ))}
                    </>
                  ) : (
                    <span>{tlsValidation.error}</span>
                  )}
                </AlertDescription>
              </Alert>
            )}

            {formError && (
              <Alert variant="destructive">
                <AlertDescription>{formError}</AlertDescription>
              </Alert>
            )}

            <DialogFooter>
              <Button type="button" variant="outline" onClick={() => setTlsDialogOpen(false)}>
                Cancel
              </Button>
              <Button type="submit" disabled={saving}>
                {saving ? 'Saving...' : editingTls ? 'Update' : 'Create'}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>

      {/* Variable Create/Edit Dialog */}
      <Dialog open={varDialogOpen} onOpenChange={setVarDialogOpen}>
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>
              {editingVar
                ? `Edit Variable: ${editingVar.name} (${editingVar.scope})`
                : 'New Global Variable'}
            </DialogTitle>
            <DialogDescription>
              Environment: <span className="font-mono">{selectedEnv}</span>
            </DialogDescription>
          </DialogHeader>
          <form onSubmit={handleSaveVariable} className="space-y-3">
            <div className="grid grid-cols-2 gap-3">
              <div className="space-y-1">
                <label className="text-xs font-medium">Name</label>
                <Input
                  aria-label="Variable name"
                  value={varName}
                  onChange={(e) => setVarName(e.target.value)}
                  disabled={Boolean(editingVar)}
                  placeholder="load_vus"
                  required
                />
              </div>
              <div className="space-y-1">
                <label className="text-xs font-medium">Scope</label>
                <Input
                  aria-label="Variable scope"
                  value={varScope}
                  onChange={(e) => setVarScope(e.target.value)}
                  disabled={Boolean(editingVar)}
                  placeholder="* or payments.checkout"
                />
              </div>
            </div>

            <div className="grid grid-cols-2 gap-3 items-end">
              <div className="space-y-1">
                <label className="text-xs font-medium">Type</label>
                <Select
                  value={varSecret ? 'string' : varType}
                  onValueChange={(v) => setVarType(v as VariableValueType)}
                  disabled={varSecret}
                >
                  <SelectTrigger aria-label="Variable type">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="string">string</SelectItem>
                    <SelectItem value="integer">integer</SelectItem>
                    <SelectItem value="float">float</SelectItem>
                    <SelectItem value="bool">bool</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <div className="flex items-center justify-between rounded-md border border-border px-3 py-2">
                <span className="text-xs font-medium">Secret</span>
                <Switch
                  aria-label="Secret variable"
                  checked={varSecret}
                  onCheckedChange={(checked) => {
                    setVarSecret(checked);
                    if (checked) {
                      setVarType('string');
                    }
                  }}
                />
              </div>
            </div>

            <div className="space-y-1">
              <label className="text-xs font-medium">Value</label>
              {!varSecret && varType === 'bool' ? (
                <div className="flex items-center justify-between rounded-md border border-border px-3 py-2">
                  <span className="font-mono text-xs">{varBoolValue ? 'true' : 'false'}</span>
                  <Switch
                    aria-label="Boolean variable value"
                    checked={varBoolValue}
                    onCheckedChange={setVarBoolValue}
                  />
                </div>
              ) : (
                <Input
                  aria-label="Variable value"
                  type={varSecret ? 'password' : 'text'}
                  value={varValueInput}
                  onChange={(e) => setVarValueInput(e.target.value)}
                  placeholder={
                    varSecret && editingVar
                      ? 'Leave blank to keep existing secret'
                      : varType === 'integer'
                        ? '100'
                        : varType === 'float'
                          ? '0.95'
                          : 'us-west-2'
                  }
                  required={!(varSecret && Boolean(editingVar))}
                />
              )}
            </div>

            <div className="space-y-1">
              <label className="text-xs font-medium">Description</label>
              <Input
                aria-label="Variable description"
                value={varDescription}
                onChange={(e) => setVarDescription(e.target.value)}
                placeholder="Optional description"
              />
            </div>

            {formError && (
              <Alert variant="destructive">
                <AlertDescription>{formError}</AlertDescription>
              </Alert>
            )}

            <DialogFooter>
              <Button type="button" variant="outline" onClick={() => setVarDialogOpen(false)}>
                Cancel
              </Button>
              <Button type="submit" disabled={saving}>
                {saving ? 'Saving...' : editingVar ? 'Update' : 'Create'}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>

      {/* Delete Confirmation / 409 Conflict Dialog */}
      <Dialog
        open={Boolean(deleteTarget)}
        onOpenChange={(open) => {
          if (!open) {
            setDeleteTarget(null);
            setDeleteConflictRefs(null);
            setDeleteError(null);
          }
        }}
      >
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>Delete Profile</DialogTitle>
            <DialogDescription>
              Delete {deleteTarget?.kind} profile "{selectedEnv}/{deleteTarget?.name}"?
            </DialogDescription>
          </DialogHeader>

          {deleteError && (
            <Alert variant="destructive">
              <AlertTriangle className="size-4" />
              <AlertTitle>
                {deleteConflictRefs ? 'Profile In Use (409 Conflict)' : 'Delete Failed'}
              </AlertTitle>
              <AlertDescription className="text-xs space-y-1">
                <p>{deleteError}</p>
                {deleteConflictRefs && deleteConflictRefs.length > 0 && (
                  <p className="font-mono">
                    Referenced by: {deleteConflictRefs.join(', ')}
                  </p>
                )}
              </AlertDescription>
            </Alert>
          )}

          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => setDeleteTarget(null)}
            >
              Cancel
            </Button>
            {deleteConflictRefs ? (
              <Button
                type="button"
                variant="destructive"
                disabled={deleting}
                onClick={() => void handleConfirmDelete(true)}
              >
                {deleting ? 'Deleting...' : 'Force Delete'}
              </Button>
            ) : (
              <Button
                type="button"
                variant="destructive"
                disabled={deleting}
                onClick={() => void handleConfirmDelete(false)}
              >
                {deleting ? 'Deleting...' : 'Delete'}
              </Button>
            )}
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
