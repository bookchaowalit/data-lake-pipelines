"""Consume explicit domain CLIs; no direct scraper imports or external messages."""
import argparse
import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from discovery.profile import enrich, load_profile
from data_lake.workspace import WORKSPACE, product_path

ROOT=Path(__file__).resolve().parents[3]
CATEGORY_REGISTRY=ROOT/'systems/architecture/discovery-category-registry-v1.json'


def category_coverage(registry, *, domain=None, state=None):
    """Return category coverage without invoking any source or network."""
    allowed_states={'observed-live', 'adapter-capable', 'source-registration-required'}
    if state is not None and state not in allowed_states:
        raise ValueError('unknown category coverage state')
    products=[]
    rows=[]
    for product in registry['products']:
        if domain and product['domain'] != domain:
            continue
        categories=[category for category in product['categories'] if state is None or category['state']==state]
        products.append({'product_id':product['product_id'], 'domain':product['domain'], 'categories':categories})
        rows.extend(categories)
    counts={value:sum(row['state']==value for row in rows) for value in allowed_states}
    return {
        'contract':'discovery.portfolio.coverage.v1',
        'registry':registry['contract'],
        'updated':registry['updated'],
        'products':products,
        'summary':{
            'declared_categories':len(rows),
            'observed_live':counts['observed-live'],
            'adapter_capable_without_current_record':counts['adapter-capable'],
            'source_registration_required':counts['source-registration-required'],
            'registered_adapter_capabilities':counts['observed-live']+counts['adapter-capable'],
        },
    }


def select_items(payload, now, *, open_only=False, query='', max_age_hours=72, starting_within_days=None, upcoming_within_days=None):
    if starting_within_days is not None and starting_within_days < 0:
        raise ValueError('starting window must be nonnegative')
    if upcoming_within_days is not None and upcoming_within_days < 0:
        raise ValueError('upcoming window must be nonnegative')
    selected=[]
    for item in payload['items']:
        checked=datetime.fromisoformat(item['provenance']['checked_at'].replace('Z','+00:00'))
        fresh=timedelta(0) <= now-checked <= timedelta(hours=max_age_hours)
        deadline=item['deadline']
        deadline_at=deadline.get('at') if deadline['kind']=='fixed' else None
        deadline_time=datetime.fromisoformat(deadline_at.replace('Z','+00:00')) if deadline_at else None
        expired=bool(deadline_time and deadline_time <= now)
        days_until_deadline=((deadline_time-now).total_seconds()/86400) if deadline_time else None
        availability=item.get('availability') or {}
        starts_at=availability.get('starts_at')
        start_time=datetime.fromisoformat(starts_at.replace('Z','+00:00')) if starts_at else None
        not_started=bool(start_time and start_time > now)
        days_until_start=((start_time-now).total_seconds()/86400) if start_time else None
        if query.casefold() not in (item['title']+' '+item['category']).casefold():continue
        if starting_within_days is not None and (days_until_start is None or days_until_start < 0 or days_until_start > starting_within_days):continue
        if upcoming_within_days is not None:
            starts_soon=days_until_start is not None and 0 <= days_until_start <= upcoming_within_days
            deadline_soon=days_until_deadline is not None and 0 <= days_until_deadline <= upcoming_within_days
            if not (starts_soon or deadline_soon):continue
        continuous_unknown_deadline = deadline['kind']=='unknown' and availability.get('kind')=='continuous'
        if open_only and (not fresh or expired or not_started or item['status']!='open' or (deadline['kind']=='unknown' and not continuous_unknown_deadline) or item.get('record_kind')=='directory'):continue
        label='scheduled' if not_started else ('expired' if expired else item['status'])
        row={'schema_version':payload['schema_version'], 'product':payload['source'], 'freshness':'fresh' if fresh else 'stale', 'availability':label, 'item':item}
        if starts_at:
            row['availability_starts_at']=starts_at
            row['days_until_start']=round(days_until_start, 2)
        if deadline_at:
            row['deadline_at']=deadline_at
            row['days_until_deadline']=round(days_until_deadline, 2)
        if upcoming_within_days is not None:
            row['queue_reasons']=[reason for reason, matched in (
                ('availability_start', days_until_start is not None and 0 <= days_until_start <= upcoming_within_days),
                ('deadline', days_until_deadline is not None and 0 <= days_until_deadline <= upcoming_within_days),
            ) if matched]
        selected.append(row)
    return selected


def capture_target(product):
    repo = product_path(product['local_path']).resolve()
    if not repo.is_relative_to(WORKSPACE.resolve()):
        raise ValueError('product outside portfolio boundary')
    return repo, product['id'].replace('-', '_')


def read_checkout_config(path, repo):
    try:
        if path.is_file() and path.resolve().is_relative_to(repo):
            value = json.loads(path.read_text(encoding='utf-8'))
            if isinstance(value, dict):
                return value
    except (OSError, RuntimeError, ValueError):
        pass
    return {}


def check_product_routes(product, source_ids):
    try:
        repo, package_name = capture_target(product)
        if not repo.is_dir():
            return 'missing-checkout', source_ids
        package = repo / 'src' / package_name
        runner = package / 'capture.py'
        if not runner.is_file() or not runner.resolve().is_relative_to(repo):
            return 'missing-runner', source_ids
    except ValueError:
        return 'outside-workspace', source_ids
    except (OSError, RuntimeError):
        return 'checkout-unavailable', source_ids

    registration = read_checkout_config(repo / 'sources.json', repo)
    registered = registration.get('enabled_sources')
    if registration.get('network_enabled') is not True or not isinstance(registered, list):
        return 'invalid-registration', source_ids
    base_id = read_checkout_config(package / 'source.json', repo).get('id')
    if not isinstance(base_id, str) or not base_id:
        return 'invalid-source-config', source_ids

    invalid = []
    for source_id in source_ids:
        selected = base_id if source_id is None else source_id
        if selected not in registered:
            invalid.append(source_id)
        elif selected != base_id:
            config = read_checkout_config(package / f'source-{selected}.json', repo)
            if config.get('id') != selected:
                invalid.append(source_id)
    return ('unready-sources' if invalid else 'ready'), invalid


def portfolio_preflight(products):
    """Check local routes without importing product packages or running capture."""
    workspace_ready = (WORKSPACE / 'github').is_dir()
    rows = []
    for product in products:
        source_ids = product.get('enabled_source_ids') or [None]
        status, invalid = (
            check_product_routes(product, source_ids)
            if workspace_ready else ('workspace-unavailable', source_ids)
        )
        rows.append({
            'product_id': product['id'],
            'status': status,
            'sources_expected': len(source_ids),
            'sources_ready': len(source_ids) - len(invalid),
            'unready_source_ids': invalid,
        })
    ready_count = sum(row['status'] == 'ready' for row in rows)
    status = 'ready' if ready_count == len(rows) else 'blocked'
    return {
        'contract': 'discovery.portfolio.preflight.v1',
        'status': status if workspace_ready else 'workspace-unavailable',
        'summary': {
            'products_expected': len(rows),
            'products_ready': ready_count,
            'sources_expected': sum(row['sources_expected'] for row in rows),
            'sources_ready': sum(row['sources_ready'] for row in rows),
        },
        'products': rows,
    }


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['acquire','list','queue','status','coverage','preflight'])
    parser.add_argument('--domain')
    parser.add_argument('--state', choices=['observed-live', 'adapter-capable', 'source-registration-required'])
    parser.add_argument('--query',default='')
    parser.add_argument('--open-only',action='store_true')
    parser.add_argument('--profile', help='Explicit private discovery.profile.v1 JSON; never persisted')
    parser.add_argument('--deadline-within-days', type=int, help='Keep fixed deadlines within this future window')
    parser.add_argument('--starting-within-days', type=int, help='Keep scheduled availability starts within this future window')
    parser.add_argument('--upcoming-within-days', type=int, help='Keep records with a future availability start or fixed deadline within this window')
    args=parser.parse_args(argv)
    if args.starting_within_days is not None and args.starting_within_days < 0:
        parser.error('--starting-within-days must be nonnegative')
    if args.upcoming_within_days is not None and args.upcoming_within_days < 0:
        parser.error('--upcoming-within-days must be nonnegative')
    if args.command in {'coverage', 'preflight'} and any((
        args.query, args.open_only, args.profile, args.deadline_within_days is not None,
        args.starting_within_days is not None, args.upcoming_within_days is not None,
    )):
        parser.error(f'{args.command} does not accept record filters')
    if args.command == 'queue' and args.starting_within_days is not None and args.upcoming_within_days is not None:
        parser.error('queue accepts one of --upcoming-within-days or --starting-within-days')
    if args.command == 'queue' and args.upcoming_within_days is None:
        args.upcoming_within_days = args.starting_within_days if args.starting_within_days is not None else 30
        args.starting_within_days = None
    manifest=json.loads((ROOT/'systems/architecture/discovery-portfolio-v1.json').read_text())
    if args.command == 'coverage':
        registry=json.loads(CATEGORY_REGISTRY.read_text())
        output=category_coverage(registry, domain=args.domain, state=args.state)
        print(json.dumps(output,indent=2,ensure_ascii=False))
        return 0
    if args.state is not None:
        parser.error('--state requires the coverage command')
    products=[p for p in manifest['products'] if p.get('live_sources_enabled') and (not args.domain or p['domain']==args.domain)]
    if not products:parser.error('no enabled source pilot for this domain')
    if args.command == 'preflight':
        output = portfolio_preflight(products)
        print(json.dumps(output, indent=2))
        return 0 if output['status'] == 'ready' else 1
    result={'contract':'discovery.portfolio.v1','command':args.command,'sources':[],'items':[]}
    now=datetime.now(timezone.utc)
    if args.profile:
        profile_path = Path(args.profile)
        if not profile_path.is_absolute() and not profile_path.exists():
            profile_path = ROOT / profile_path
        profile = load_profile(profile_path)
    else:
        profile = None
    runtime_root = Path((os.environ.get('SOLO_DATA_LAKE_ROOT') or '').strip() or ROOT).expanduser().resolve()
    for product in products:
        repo, package_name = capture_target(product)
        command='records' if args.command in {'list','queue'} else args.command
        module=package_name+'.capture'
        source_ids=product.get('enabled_source_ids') or [None]
        for source_id in source_ids:
            invocation=[sys.executable,'-m',module,command,'--lake',str(repo/'data/lake'),'--state-dir',str(repo/'data/control')]
            if source_id is not None:
                invocation.extend(['--source-id',source_id])
            try:
                run=subprocess.run(
                    invocation,
                    cwd=repo,
                    env={
                        **os.environ,
                        'PYTHONPATH':str(repo/'src'),
                        'PYTHONIOENCODING':'utf-8',
                        'SOLO_DATA_LAKE_ROOT':str(runtime_root),
                    },
                    capture_output=True,
                    text=True,
                    encoding='utf-8',
                    timeout=90,
                )
            except (OSError, subprocess.TimeoutExpired):
                result['sources'].append({'product':product['id'],'source_id':source_id,'status':'unavailable'})
                continue
            if run.returncode:
                result['sources'].append({'product':product['id'],'source_id':source_id,'status':'unavailable'})
                continue
            try:
                payload=json.loads(run.stdout)
            except json.JSONDecodeError:
                result['sources'].append({'product':product['id'],'source_id':source_id,'status':'invalid-output'})
                continue
            if args.command in {'list','queue'}:
                if payload.get('schema_version') != product['live_schema_version'] or payload.get('source') != product['id'] or payload.get('data_status') != 'live':
                    result['sources'].append({'product':product['id'],'source_id':source_id,'status':'invalid-contract'})
                    continue
                result['sources'].append({'product':product['id'],'source_id':source_id,'status':'ok','checked_at':payload['retrieved_at']})
                result['items'].extend(select_items(payload,now,open_only=args.open_only,query=args.query,starting_within_days=args.starting_within_days,upcoming_within_days=args.upcoming_within_days))
            else:
                result['sources'].append({'product':product['id'],'source_id':source_id,'status':'unavailable',**payload})
    if args.command == 'queue':
        result['items'].sort(key=lambda row:min(value for value in (row.get('availability_starts_at'),row.get('deadline_at')) if value) if row.get('availability_starts_at') or row.get('deadline_at') else '9999')
        result['queue']={'window_days':args.upcoming_within_days,'matches':'future availability starts or fixed deadlines'}
    else:
        result['items'].sort(key=lambda row:(row['item']['deadline']['at'] or '9999',row['item']['title']))
    if profile is not None:
        result['items'] = enrich(result['items'], profile, now=now, deadline_within_days=args.deadline_within_days)
        result['matching'] = {'profile_version': profile['profile_version'], 'stored': False, 'interpretation': 'triage only; verify official terms'}
    elif args.deadline_within_days is not None:
        raise ValueError('--deadline-within-days requires --profile')
    result['partial']=any(s.get('status') in {'unavailable','invalid-output','invalid-contract','failed','quarantined'} for s in result['sources'])
    print(json.dumps(result,indent=2,ensure_ascii=False))
    return 1 if result['partial'] else 0


if __name__=='__main__':raise SystemExit(main())
