import type { AnchorHTMLAttributes, MouseEvent } from 'react';
import { useEffect, useState } from 'react';

export interface LocationState {
  pathname: string;
  search: string;
  href: string;
}

function currentLocation(): LocationState {
  return {
    pathname: window.location.pathname || '/',
    search: window.location.search || '',
    href: window.location.href,
  };
}

export function navigate(to: string, replace = false): void {
  if (replace) {
    window.history.replaceState(null, '', to);
  } else {
    window.history.pushState(null, '', to);
  }
  window.dispatchEvent(new Event('fuseflow:navigate'));
}

export function useLocation(): LocationState {
  const [location, setLocation] = useState<LocationState>(() => currentLocation());
  useEffect(() => {
    const update = () => setLocation(currentLocation());
    window.addEventListener('popstate', update);
    window.addEventListener('fuseflow:navigate', update);
    return () => {
      window.removeEventListener('popstate', update);
      window.removeEventListener('fuseflow:navigate', update);
    };
  }, []);
  return location;
}

interface LinkProps extends AnchorHTMLAttributes<HTMLAnchorElement> {
  to: string;
}

export function Link({ to, onClick, children, ...rest }: LinkProps) {
  const handleClick = (event: MouseEvent<HTMLAnchorElement>) => {
    onClick?.(event);
    if (event.defaultPrevented) {
      return;
    }
    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) {
      return;
    }
    event.preventDefault();
    navigate(to);
  };
  return (
    <a href={to} onClick={handleClick} {...rest}>
      {children}
    </a>
  );
}

export interface ParsedRoute {
  page:
    | 'login'
    | 'workflows'
    | 'start'
    | 'workflow-detail'
    | 'schedules'
    | 'task-queues'
    | 'admin-namespaces'
    | 'admin-users'
    | 'admin-api-keys'
    | 'admin-search-attributes'
    | 'admin-cluster'
    | 'not-found';
  namespace?: string;
  workflowId?: string;
}

export function parseRoute(pathname: string): ParsedRoute {
  const parts = pathname.split('/').filter(Boolean).map(decodeURIComponent);
  if (parts.length === 0) {
    return { page: 'not-found' };
  }
  if (parts[0] === 'login') {
    return { page: 'login' };
  }
  if (parts[0] === 'admin') {
    if (parts[1] === 'namespaces') return { page: 'admin-namespaces' };
    if (parts[1] === 'users') return { page: 'admin-users' };
    if (parts[1] === 'api-keys') return { page: 'admin-api-keys' };
    if (parts[1] === 'search-attributes') return { page: 'admin-search-attributes' };
    if (parts[1] === 'cluster') return { page: 'admin-cluster' };
    return { page: 'not-found' };
  }
  if (parts[0] === 'n' && parts[1]) {
    const namespace = parts[1];
    if (parts[2] === 'workflows' && parts[3]) {
      return { page: 'workflow-detail', namespace, workflowId: parts[3] };
    }
    if (parts[2] === 'workflows') return { page: 'workflows', namespace };
    if (parts[2] === 'start') return { page: 'start', namespace };
    if (parts[2] === 'schedules') return { page: 'schedules', namespace };
    if (parts[2] === 'task-queues') return { page: 'task-queues', namespace };
  }
  return { page: 'not-found' };
}
