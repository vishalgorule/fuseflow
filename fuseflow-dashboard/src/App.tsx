import { useEffect } from 'react';
import { AuthProvider, useAuth } from './auth';
import { AdminApiKeysPage, AdminClusterPage, AdminNamespacesPage, AdminSearchAttributesPage, AdminUsersPage } from './pages/AdminPages';
import { LoginPage } from './pages/LoginPage';
import { SchedulesPage } from './pages/SchedulesPage';
import { StartWorkflowPage } from './pages/StartWorkflowPage';
import { TaskQueuesPage } from './pages/TaskQueuesPage';
import { WorkflowDetailPage } from './pages/WorkflowDetailPage';
import { WorkflowListPage } from './pages/WorkflowListPage';
import { Link, navigate, parseRoute, useLocation } from './router';
import { Notice } from './ui';
import type { MeView } from './api/types';

function homeFor(user: MeView): string {
  if (user.namespaces.length > 0) {
    return `/n/${encodeURIComponent(user.namespaces[0])}/workflows`;
  }
  if (user.role === 'admin') {
    return '/admin/namespaces';
  }
  return '/not-allowed';
}

export default function App() {
  return (
    <AuthProvider>
      <AppContent />
    </AuthProvider>
  );
}

function AppContent() {
  const { user, ready, canWrite, isAdmin, logout } = useAuth();
  const location = useLocation();
  const route = parseRoute(location.pathname);
  const searchParams = new URLSearchParams(location.search);

  useEffect(() => {
    if (ready && user && (route.page === 'login' || route.page === 'not-found') && route.page === 'login') {
      navigate(homeFor(user), true);
    }
  }, [ready, user, route.page]);

  useEffect(() => {
    if (ready && user && location.pathname === '/') {
      navigate(homeFor(user), true);
    }
  }, [ready, user, location.pathname]);

  if (!ready) {
    return (
      <main className="login-page">
        <p className="muted">Loading...</p>
      </main>
    );
  }

  if (!user) {
    return <LoginPage search={location.search} />;
  }

  if (route.page === 'login') {
    return (
      <main className="login-page">
        <p className="muted">Loading...</p>
      </main>
    );
  }

  const namespace = route.namespace;
  const namespaceAllowed = !namespace || user.namespaces.includes(namespace);
  const adminRoute =
    route.page === 'admin-namespaces' ||
    route.page === 'admin-users' ||
    route.page === 'admin-api-keys' ||
    route.page === 'admin-search-attributes' ||
    route.page === 'admin-cluster';

  const switchNamespace = (next: string) => {
    if (!next) return;
    const section =
      route.page === 'schedules' || route.page === 'task-queues' ? `/${route.page}` : '/workflows';
    navigate(`/n/${encodeURIComponent(next)}${section}`);
  };

  const navLink = (target: string, label: string) => {
    const active = location.pathname === target || location.pathname.startsWith(`${target}/`);
    return (
      <Link to={target} className={active ? 'nav-link active' : 'nav-link'}>
        {label}
      </Link>
    );
  };

  let content: React.ReactNode;
  if (route.page === 'not-found' || location.pathname === '/not-allowed') {
    content = (
      <div>
        <h1>Page not found</h1>
        <p className="muted">The page does not exist.</p>
        <Link to={homeFor(user)}>Go to the home page</Link>
      </div>
    );
  } else if (adminRoute && !isAdmin) {
    content = <Notice kind="error">This page is only for admin users.</Notice>;
  } else if (namespace && !namespaceAllowed) {
    content = (
      <div>
        <h1>Not allowed</h1>
        <p>Your account is not bound to namespace "{namespace}".</p>
        <Link to={homeFor(user)}>Go to an allowed namespace</Link>
      </div>
    );
  } else if (route.page === 'admin-namespaces') {
    content = <AdminNamespacesPage />;
  } else if (route.page === 'admin-users') {
    content = <AdminUsersPage />;
  } else if (route.page === 'admin-api-keys') {
    content = <AdminApiKeysPage />;
  } else if (route.page === 'admin-search-attributes') {
    content = <AdminSearchAttributesPage />;
  } else if (route.page === 'admin-cluster') {
    content = <AdminClusterPage />;
  } else if (!namespace) {
    content = (
      <div>
        <h1>No namespace selected</h1>
        <p className="muted">Pick a namespace from the top bar, or ask an admin for a binding.</p>
      </div>
    );
  } else if (route.page === 'workflows') {
    content = <WorkflowListPage namespace={namespace} canWrite={canWrite} />;
  } else if (route.page === 'start') {
    content = <StartWorkflowPage namespace={namespace} canWrite={canWrite} />;
  } else if (route.page === 'workflow-detail' && route.workflowId) {
    content = (
      <WorkflowDetailPage
        namespace={namespace}
        workflowId={route.workflowId}
        runIdParam={searchParams.get('runId') ?? undefined}
        canWrite={canWrite}
      />
    );
  } else if (route.page === 'schedules') {
    content = <SchedulesPage namespace={namespace} canWrite={canWrite} />;
  } else if (route.page === 'task-queues') {
    content = <TaskQueuesPage namespace={namespace} canWrite={canWrite} />;
  } else {
    content = (
      <div>
        <h1>Page not found</h1>
        <Link to={homeFor(user)}>Go to the home page</Link>
      </div>
    );
  }

  return (
    <div className="app-shell">
      <header className="topbar">
        <Link to={homeFor(user)} className="brand">
          FuseFlow
        </Link>
        <div className="topbar-controls">
          {user.namespaces.length > 0 ? (
            <label className="inline namespace-picker">
              Namespace
              <select value={namespace ?? user.namespaces[0]} onChange={(event) => switchNamespace(event.target.value)}>
                {user.namespaces.map((name) => (
                  <option key={name} value={name}>
                    {name}
                  </option>
                ))}
              </select>
            </label>
          ) : null}
          <span className="user-meta">
            {user.username} ({user.role})
          </span>
          <button type="button" className="secondary small" onClick={() => void logout()}>
            Log out
          </button>
        </div>
      </header>
      <div className="body-layout">
        <nav className="sidebar" aria-label="Main navigation">
          {namespace ? (
            <>
              <div className="nav-group-title">{namespace}</div>
              {navLink(`/n/${encodeURIComponent(namespace)}/workflows`, 'Workflows')}
              {canWrite ? navLink(`/n/${encodeURIComponent(namespace)}/start`, 'Start Workflow') : null}
              {navLink(`/n/${encodeURIComponent(namespace)}/schedules`, 'Schedules')}
              {navLink(`/n/${encodeURIComponent(namespace)}/task-queues`, 'Task Queues')}
            </>
          ) : null}
          {isAdmin ? (
            <>
              <div className="nav-group-title">Admin</div>
              {navLink('/admin/namespaces', 'Namespaces')}
              {navLink('/admin/users', 'Users')}
              {navLink('/admin/api-keys', 'API Keys')}
              {navLink('/admin/search-attributes', 'Search Attributes')}
              {navLink('/admin/cluster', 'Cluster')}
            </>
          ) : null}
        </nav>
        <main className="content">{content}</main>
      </div>
    </div>
  );
}
