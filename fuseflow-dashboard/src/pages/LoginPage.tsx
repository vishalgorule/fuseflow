import { useState } from 'react';
import type { FormEvent } from 'react';
import { useAuth } from '../auth';
import { navigate } from '../router';
import { Notice } from '../ui';
import { formatError } from '../utils';

export function LoginPage({ search }: { search: string }) {
  const { login } = useAuth();
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const expired = search.includes('expired=1');

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    setError(null);
    if (!username.trim() || !password) {
      setError('Enter your username and password.');
      return;
    }
    setBusy(true);
    try {
      const user = await login(username.trim(), password);
      if (user.namespaces.length > 0) {
        navigate(`/n/${encodeURIComponent(user.namespaces[0])}/workflows`, true);
      } else if (user.role === 'admin') {
        navigate('/admin/namespaces', true);
      } else {
        navigate('/', true);
      }
    } catch (err) {
      setError(formatError(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <main className="login-page">
      <section className="login-card">
        <h1>FuseFlow Dashboard</h1>
        <p className="muted">Sign in with your FuseFlow account.</p>
        {expired ? <Notice kind="warning">Your session ended. Sign in again.</Notice> : null}
        {error ? <Notice kind="error">{error}</Notice> : null}
        <form onSubmit={submit} className="stack">
          <label>
            Username
            <input
              name="username"
              autoComplete="username"
              value={username}
              onChange={(event) => setUsername(event.target.value)}
            />
          </label>
          <label>
            Password
            <input
              name="password"
              type="password"
              autoComplete="current-password"
              value={password}
              onChange={(event) => setPassword(event.target.value)}
            />
          </label>
          <button type="submit" disabled={busy}>
            {busy ? 'Signing in...' : 'Sign in'}
          </button>
        </form>
      </section>
    </main>
  );
}
