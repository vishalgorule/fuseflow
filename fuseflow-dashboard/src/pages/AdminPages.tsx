import { useCallback, useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import {
  api,
  createApiKey,
  describeCluster,
  listAdminSearchAttributes,
  listApiKeys,
  listNamespaces,
  listUsers,
} from '../api/client';
import type {
  ApiKeyRecord,
  ClusterInfo,
  CreatedApiKey,
  NamespaceRecord,
  SearchAttributeRecord,
  UserView,
} from '../api/types';
import { CopyButton, DataTable, JsonBlock, Notice, PageHeader, Spinner } from '../ui';
import { formatDate, formatError } from '../utils';

export function AdminNamespacesPage() {
  const [namespaces, setNamespaces] = useState<NamespaceRecord[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [message, setMessage] = useState<string | null>(null);
  const [editing, setEditing] = useState<NamespaceRecord | null>(null);
  const [name, setName] = useState('');
  const [description, setDescription] = useState('');
  const [ownerEmail, setOwnerEmail] = useState('');
  const [retentionDays, setRetentionDays] = useState('30');
  const [apiRateLimitRps, setApiRateLimitRps] = useState('');
  const [taskQueueRateLimitOps, setTaskQueueRateLimitOps] = useState('');
  const [historyArchival, setHistoryArchival] = useState(false);
  const [visibilityArchival, setVisibilityArchival] = useState(false);
  const [archivalUri, setArchivalUri] = useState('');
  const [busy, setBusy] = useState(false);

  const load = useCallback(async () => {
    setLoading(true);
    try {
      setNamespaces(await listNamespaces());
      setError(null);
    } catch (err) {
      setError(formatError(err));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  const resetForm = () => {
    setEditing(null);
    setName('');
    setDescription('');
    setOwnerEmail('');
    setRetentionDays('30');
    setApiRateLimitRps('');
    setTaskQueueRateLimitOps('');
    setHistoryArchival(false);
    setVisibilityArchival(false);
    setArchivalUri('');
  };

  const startEdit = (record: NamespaceRecord) => {
    setEditing(record);
    setName(record.name);
    setDescription(record.description ?? '');
    setOwnerEmail(record.ownerEmail ?? '');
    setRetentionDays(record.retentionDays == null ? '' : String(record.retentionDays));
    setApiRateLimitRps(record.apiRateLimitRps == null ? '' : String(record.apiRateLimitRps));
    setTaskQueueRateLimitOps(
      record.taskQueueRateLimitOps == null ? '' : String(record.taskQueueRateLimitOps),
    );
    setHistoryArchival(Boolean(record.historyArchival));
    setVisibilityArchival(Boolean(record.visibilityArchival));
    setArchivalUri(record.archivalUri ?? '');
  };

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    setError(null);
    setMessage(null);
    if (!name.trim()) {
      setError('Namespace name is required.');
      return;
    }
    const body: Record<string, unknown> = {
      description: description.trim() || null,
      ownerEmail: ownerEmail.trim() || null,
      retentionDays: retentionDays.trim() ? Number(retentionDays) : null,
      apiRateLimitRps: apiRateLimitRps.trim() ? Number(apiRateLimitRps) : null,
      taskQueueRateLimitOps: taskQueueRateLimitOps.trim() ? Number(taskQueueRateLimitOps) : null,
      historyArchival,
      visibilityArchival,
      archivalUri: archivalUri.trim() || null,
    };
    setBusy(true);
    try {
      if (editing) {
        await api.patch(`/v1/admin/namespaces/${encodeURIComponent(editing.name)}`, body);
        setMessage(`Namespace ${editing.name} updated.`);
      } else {
        body.name = name.trim();
        await api.post('/v1/admin/namespaces', body);
        setMessage(`Namespace ${name.trim()} created.`);
      }
      resetForm();
      await load();
    } catch (err) {
      setError(formatError(err));
    } finally {
      setBusy(false);
    }
  };

  const deprecate = async (record: NamespaceRecord) => {
    if (!window.confirm(`Deprecate namespace ${record.name}? New workflow starts will stop.`)) return;
    setError(null);
    setMessage(null);
    try {
      await api.post(`/v1/admin/namespaces/${encodeURIComponent(record.name)}/deprecate`);
      setMessage(`Namespace ${record.name} deprecated.`);
      await load();
    } catch (err) {
      setError(formatError(err));
    }
  };

  const remove = async (record: NamespaceRecord) => {
    const force = window.confirm(
      `Force delete ${record.name}?\n\nOK = force delete (removes data). Cancel = delete only if empty.`,
    );
    if (!window.confirm(`Delete namespace ${record.name}? This cannot be undone.`)) return;
    setError(null);
    setMessage(null);
    try {
      await api.delete(
        `/v1/admin/namespaces/${encodeURIComponent(record.name)}`,
        { force },
      );
      setMessage(`Namespace ${record.name} deleted.`);
      if (editing?.name === record.name) resetForm();
      await load();
    } catch (err) {
      setError(formatError(err));
    }
  };

  return (
    <div>
      <PageHeader title="Namespaces" subtitle="Create namespaces and manage retention, limits, and archival." />
      {error ? <Notice kind="error">{error}</Notice> : null}
      {message ? <Notice kind="success">{message}</Notice> : null}

      <section className="card">
        <h2>{editing ? `Edit namespace ${editing.name}` : 'Create namespace'}</h2>
        <form className="form-grid" onSubmit={submit}>
          <label>
            Name *
            <input value={name} onChange={(event) => setName(event.target.value)} disabled={Boolean(editing)} required />
          </label>
          <label>
            Description
            <input value={description} onChange={(event) => setDescription(event.target.value)} />
          </label>
          <label>
            Owner email
            <input value={ownerEmail} onChange={(event) => setOwnerEmail(event.target.value)} type="email" />
          </label>
          <label>
            Retention days
            <input value={retentionDays} onChange={(event) => setRetentionDays(event.target.value)} inputMode="numeric" />
          </label>
          <label>
            API rate limit (requests/s)
            <input value={apiRateLimitRps} onChange={(event) => setApiRateLimitRps(event.target.value)} inputMode="numeric" />
          </label>
          <label>
            Task queue rate limit (ops/s)
            <input value={taskQueueRateLimitOps} onChange={(event) => setTaskQueueRateLimitOps(event.target.value)} inputMode="numeric" />
          </label>
          <label className="inline checkbox">
            <input type="checkbox" checked={historyArchival} onChange={(event) => setHistoryArchival(event.target.checked)} />
            History archival
          </label>
          <label className="inline checkbox">
            <input type="checkbox" checked={visibilityArchival} onChange={(event) => setVisibilityArchival(event.target.checked)} />
            Visibility archival
          </label>
          <label className="wide">
            Archival URI
            <input value={archivalUri} onChange={(event) => setArchivalUri(event.target.value)} placeholder="s3://bucket/prefix" />
          </label>
          <div className="wide form-actions">
            <button type="submit" disabled={busy}>
              {editing ? 'Save namespace' : 'Create namespace'}
            </button>
            {editing ? (
              <button type="button" className="secondary" onClick={resetForm}>
                Cancel edit
              </button>
            ) : null}
          </div>
        </form>
      </section>

      <section className="card">
        <h2>All namespaces</h2>
        {loading ? <Spinner /> : null}
        <DataTable
          headers={['Name', 'Status', 'Namespace ID', 'Retention (days)', 'API limit', 'Queue limit', 'Actions']}
          empty={!loading && namespaces.length === 0}
        >
          {namespaces.map((record) => (
            <tr key={record.namespaceId}>
              <td>{record.name}</td>
              <td>{record.status}</td>
              <td className="mono small">{record.namespaceId}</td>
              <td>{record.retentionDays ?? '—'}</td>
              <td>{record.apiRateLimitRps ?? '—'}</td>
              <td>{record.taskQueueRateLimitOps ?? '—'}</td>
              <td className="actions-cell">
                <button type="button" className="secondary small" onClick={() => startEdit(record)}>
                  Edit
                </button>
                <button type="button" className="secondary small" onClick={() => void deprecate(record)}>
                  Deprecate
                </button>
                <button type="button" className="danger small" onClick={() => void remove(record)}>
                  Delete
                </button>
              </td>
            </tr>
          ))}
        </DataTable>
      </section>
    </div>
  );
}

export function AdminUsersPage() {
  const [users, setUsers] = useState<UserView[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [message, setMessage] = useState<string | null>(null);
  const [editingUsername, setEditingUsername] = useState<string | null>(null);
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [role, setRole] = useState('viewer');
  const [namespaces, setNamespaces] = useState('');
  const [busy, setBusy] = useState(false);

  const load = useCallback(async () => {
    setLoading(true);
    try {
      setUsers(await listUsers());
      setError(null);
    } catch (err) {
      setError(formatError(err));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  const reset = () => {
    setEditingUsername(null);
    setUsername('');
    setPassword('');
    setRole('viewer');
    setNamespaces('');
  };

  const edit = (user: UserView) => {
    setEditingUsername(user.username);
    setUsername(user.username);
    setPassword('');
    setRole(user.role);
    setNamespaces(user.namespaces.join(', '));
  };

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    setError(null);
    setMessage(null);
    if (!username.trim()) {
      setError('Username is required.');
      return;
    }
    if (!editingUsername && !password) {
      setError('Password is required for a new user.');
      return;
    }
    const list = namespaces
      .split(',')
      .map((value) => value.trim())
      .filter(Boolean);
    const body: Record<string, unknown> = { role, namespaces: list };
    if (password) body.password = password;
    setBusy(true);
    try {
      if (editingUsername) {
        await api.patch(`/v1/admin/users/${encodeURIComponent(editingUsername)}`, body);
        setMessage(`User ${editingUsername} updated.`);
      } else {
        body.username = username.trim();
        await api.post('/v1/admin/users', body);
        setMessage(`User ${username.trim()} created.`);
      }
      reset();
      await load();
    } catch (err) {
      setError(formatError(err));
    } finally {
      setBusy(false);
    }
  };

  const disable = async (user: UserView) => {
    if (!window.confirm(`Disable user ${user.username}?`)) return;
    setError(null);
    setMessage(null);
    try {
      await api.delete(`/v1/admin/users/${encodeURIComponent(user.username)}`);
      setMessage(`User ${user.username} disabled.`);
      await load();
    } catch (err) {
      setError(formatError(err));
    }
  };

  return (
    <div>
      <PageHeader title="Users" subtitle="Create local dashboard users and change roles or namespace bindings." />
      {error ? <Notice kind="error">{error}</Notice> : null}
      {message ? <Notice kind="success">{message}</Notice> : null}
      <section className="card">
        <h2>{editingUsername ? `Edit user ${editingUsername}` : 'Create user'}</h2>
        <form className="form-grid" onSubmit={submit}>
          <label>
            Username *
            <input value={username} onChange={(event) => setUsername(event.target.value)} disabled={Boolean(editingUsername)} required />
          </label>
          <label>
            Password {editingUsername ? '(leave blank to keep)' : '*'}
            <input type="password" value={password} onChange={(event) => setPassword(event.target.value)} />
          </label>
          <label>
            Role
            <select value={role} onChange={(event) => setRole(event.target.value)}>
              <option value="viewer">viewer</option>
              <option value="operator">operator</option>
              <option value="admin">admin</option>
            </select>
          </label>
          <label className="wide">
            Namespace bindings (comma separated)
            <input value={namespaces} onChange={(event) => setNamespaces(event.target.value)} placeholder="orders, billing" />
          </label>
          <div className="wide form-actions">
            <button type="submit" disabled={busy}>
              {editingUsername ? 'Save user' : 'Create user'}
            </button>
            {editingUsername ? (
              <button type="button" className="secondary" onClick={reset}>
                Cancel edit
              </button>
            ) : null}
          </div>
        </form>
      </section>
      <section className="card">
        <h2>All users</h2>
        {loading ? <Spinner /> : null}
        <DataTable
          headers={['Username', 'Role', 'Namespaces', 'Disabled', 'Created', 'Actions']}
          empty={!loading && users.length === 0}
        >
          {users.map((user) => (
            <tr key={user.userId || user.username}>
              <td>{user.username}</td>
              <td>{user.role}</td>
              <td>{user.namespaces.join(', ') || '—'}</td>
              <td>{user.disabled ? 'Yes' : 'No'}</td>
              <td>{formatDate(user.createdAt)}</td>
              <td className="actions-cell">
                <button type="button" className="secondary small" onClick={() => edit(user)}>
                  Edit
                </button>
                <button type="button" className="danger small" disabled={user.disabled} onClick={() => void disable(user)}>
                  Disable
                </button>
              </td>
            </tr>
          ))}
        </DataTable>
      </section>
    </div>
  );
}

export function AdminApiKeysPage() {
  const [keys, setKeys] = useState<ApiKeyRecord[]>([]);
  const [namespaces, setNamespaces] = useState<NamespaceRecord[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [created, setCreated] = useState<CreatedApiKey | null>(null);
  const [scope, setScope] = useState('read');
  const [namespace, setNamespace] = useState('');
  const [busy, setBusy] = useState(false);

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const [keysResponse, namespacesResponse] = await Promise.all([listApiKeys(), listNamespaces()]);
      setKeys(keysResponse);
      setNamespaces(namespacesResponse);
      setNamespace((current) => current || namespacesResponse[0]?.name || '');
      setError(null);
    } catch (err) {
      setError(formatError(err));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  const create = async (event: FormEvent) => {
    event.preventDefault();
    setError(null);
    setCreated(null);
    if (scope !== 'admin' && !namespace) {
      setError('Select a namespace for this key scope.');
      return;
    }
    setBusy(true);
    try {
      const result = await createApiKey(scope === 'admin' ? '' : namespace, scope);
      setCreated(result);
      await load();
    } catch (err) {
      setError(formatError(err));
    } finally {
      setBusy(false);
    }
  };

  const revoke = async (record: ApiKeyRecord) => {
    if (!window.confirm(`Revoke API key ${record.keyId}?`)) return;
    setError(null);
    try {
      await api.delete(`/v1/admin/api-keys/${encodeURIComponent(record.keyId)}`);
      await load();
    } catch (err) {
      setError(formatError(err));
    }
  };

  return (
    <div>
      <PageHeader title="API Keys" subtitle="The raw key is shown once at creation. Store it safely." />
      {error ? <Notice kind="error">{error}</Notice> : null}
      {created ? (
        <Notice kind="warning">
          <div>
            New API key for <strong>{created.namespace ?? 'cluster admin'}</strong> ({created.scope}):
          </div>
          <div className="key-reveal">
            <code>{created.apiKey}</code>
            <CopyButton text={created.apiKey} label="Copy key" />
          </div>
          <div>This key will not be shown again.</div>
        </Notice>
      ) : null}
      <section className="card">
        <h2>Create API key</h2>
        <form className="form-grid" onSubmit={create}>
          <label>
            Scope
            <select value={scope} onChange={(event) => setScope(event.target.value)}>
              <option value="read">read</option>
              <option value="write">write</option>
              <option value="worker">worker</option>
              <option value="admin">admin</option>
            </select>
          </label>
          <label>
            Namespace
            <select value={namespace} onChange={(event) => setNamespace(event.target.value)} disabled={scope === 'admin'}>
              {namespaces.map((record) => (
                <option key={record.namespaceId} value={record.name}>
                  {record.name}
                </option>
              ))}
            </select>
          </label>
          <div className="wide form-actions">
            <button type="submit" disabled={busy}>
              Create API key
            </button>
          </div>
        </form>
      </section>
      <section className="card">
        <h2>All API keys</h2>
        {loading ? <Spinner /> : null}
        <DataTable
          headers={['Key ID', 'Scope', 'Namespace', 'Created', 'Revoked', 'Last used', 'Actions']}
          empty={!loading && keys.length === 0}
        >
          {keys.map((key) => (
            <tr key={key.keyId}>
              <td className="mono small">{key.keyId}</td>
              <td>{key.scope}</td>
              <td>{key.namespace ?? 'cluster'}</td>
              <td>{formatDate(key.createdAt)}</td>
              <td>{formatDate(key.revokedAt)}</td>
              <td>{formatDate(key.lastUsedAt)}</td>
              <td>
                <button
                  type="button"
                  className="danger small"
                  disabled={Boolean(key.revokedAt)}
                  onClick={() => void revoke(key)}
                >
                  Revoke
                </button>
              </td>
            </tr>
          ))}
        </DataTable>
      </section>
    </div>
  );
}

export function AdminSearchAttributesPage() {
  const [attributes, setAttributes] = useState<SearchAttributeRecord[]>([]);
  const [name, setName] = useState('');
  const [type, setType] = useState('Keyword');
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const response = await listAdminSearchAttributes();
      setAttributes(response.searchAttributes ?? []);
      setError(null);
    } catch (err) {
      setError(formatError(err));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  const register = async (event: FormEvent) => {
    event.preventDefault();
    setError(null);
    if (!name.trim()) {
      setError('Attribute name is required.');
      return;
    }
    setBusy(true);
    try {
      await api.put(`/v1/admin/search-attributes/${encodeURIComponent(name.trim())}`, { type });
      setName('');
      await load();
    } catch (err) {
      setError(formatError(err));
    } finally {
      setBusy(false);
    }
  };

  const remove = async (attribute: SearchAttributeRecord) => {
    if (!window.confirm(`Remove search attribute ${attribute.name}?`)) return;
    setError(null);
    try {
      await api.delete(`/v1/admin/search-attributes/${encodeURIComponent(attribute.name)}`);
      await load();
    } catch (err) {
      setError(formatError(err));
    }
  };

  return (
    <div>
      <PageHeader title="Search Attributes" subtitle="Cluster-level custom attributes used in start, upsert, and visibility queries." />
      {error ? <Notice kind="error">{error}</Notice> : null}
      <section className="card">
        <h2>Register attribute</h2>
        <form className="form-grid" onSubmit={register}>
          <label>
            Name
            <input value={name} onChange={(event) => setName(event.target.value)} />
          </label>
          <label>
            Type
            <select value={type} onChange={(event) => setType(event.target.value)}>
              {['Keyword', 'KeywordList', 'Text', 'Int', 'Double', 'Bool', 'Datetime'].map((value) => (
                <option key={value} value={value}>
                  {value}
                </option>
              ))}
            </select>
          </label>
          <div className="wide form-actions">
            <button type="submit" disabled={busy}>
              Register
            </button>
          </div>
        </form>
      </section>
      <section className="card">
        <h2>Registered attributes</h2>
        {loading ? <Spinner /> : null}
        <DataTable
          headers={['Name', 'Type', 'Created', 'Actions']}
          empty={!loading && attributes.length === 0}
        >
          {attributes.map((attribute) => (
            <tr key={attribute.name}>
              <td>{attribute.name}</td>
              <td>{attribute.type}</td>
              <td>{formatDate(attribute.createdAt)}</td>
              <td>
                <button type="button" className="danger small" onClick={() => void remove(attribute)}>
                  Remove
                </button>
              </td>
            </tr>
          ))}
        </DataTable>
      </section>
    </div>
  );
}

export function AdminClusterPage() {
  const [cluster, setCluster] = useState<ClusterInfo | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    const load = async () => {
      try {
        const info = await describeCluster();
        if (active) {
          setCluster(info);
          setError(null);
        }
      } catch (err) {
        if (active) setError(formatError(err));
      } finally {
        if (active) setLoading(false);
      }
    };
    void load();
    return () => {
      active = false;
    };
  }, []);

  return (
    <div>
      <PageHeader title="Cluster" subtitle="Read-only cluster summary." />
      {error ? <Notice kind="error">{error}</Notice> : null}
      {loading ? <Spinner /> : null}
      {cluster ? (
        <section className="card">
          <JsonBlock value={cluster} />
        </section>
      ) : null}
    </div>
  );
}
