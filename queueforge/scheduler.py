"""RCDR: bounded, auditable robust counterfactual deadline scheduling."""
HORIZON = 12
MAX_READY_WAIT = 60.0


def edf_key(job):
    return (job['deadline_at'], -job['priority'], job['available_at'], job['id'])


def choose(jobs, now, robust=True):
    """All jobs must have deadlines and positive estimates. Single-slot forecast.

    EDF is the reference. A deviation must weakly dominate its weighted on-time
    score in every scenario, and strictly improve in at least one. Not a global
    guarantee: future arrivals, running workers and model errors are unknown.
    """
    base = sorted(jobs, key=edf_key)[:HORIZON]
    if not base:
        raise ValueError('At least one candidate required')
    ids = [j['id'] for j in base]
    scenarios = [('nominal', 1., None)]
    if robust:
        scenarios += [('fast', .8, None), ('slow', 1.25, None)]
        scenarios += [('isolated_slow:'+i, 1., i) for i in ids]

    def evaluate(order):
        scores, ontime = [], []
        for _, factor, shock in scenarios:
            t = now; good = []
            for j in order:
                t += j['estimate_seconds'] * (1.5 if j['id'] == shock else factor)
                if t <= j['deadline_at'] + 1e-9:
                    good.append(j['id'])
            good = set(good)
            scores.append(sum(1+j['priority'] for j in order if j['id'] in good))
            ontime.append(good)
        return scores, ontime

    baseline, base_good = evaluate(base)
    best, best_scores, best_good, best_rank = base[0], baseline, base_good, (0, 0)
    for j in base[1:]:
        order = [j] + [x for x in base if x['id'] != j['id']]
        scores, good = evaluate(order)
        gains = [a-b for a,b in zip(scores,baseline)]
        rank = (sum(gains), min(gains))
        if min(gains) >= 0 and rank > best_rank:
            best, best_scores, best_good, best_rank = j, scores, good, rank
    return best, {
        'policy':'rcdr' if robust else 'nominal_only', 'horizon':len(base),
        'decision_time':now,
        'snapshot':[{k:j[k] for k in ('id','deadline_at','estimate_seconds','priority','available_at')} for j in base],
        'baseline_id':base[0]['id'], 'selected_id':best['id'],
        'changed':best['id'] != base[0]['id'],
        'baseline_order':ids, 'selected_order':[best['id']]+[i for i in ids if i!=best['id']],
        'scenarios':[{'name':s[0], 'baseline_value':b, 'selected_value':a}
                     for s,b,a in zip(scenarios,baseline,best_scores)],
        'nominal_rescued':sorted(best_good[0]-base_good[0]),
        'nominal_displaced':sorted(base_good[0]-best_good[0]),
        'reason':'scenario-dominating alternative' if best['id']!=base[0]['id'] else 'no robust improvement found',
    }


def verify(decision):
    """Replay the saved forecast; verifies consistency, not authenticity or real-world outcomes."""
    if not isinstance(decision,dict) or decision.get('policy') not in ('rcdr','nominal_only'):
        return False
    try:
        _, rebuilt = choose(decision['snapshot'], decision['decision_time'],
                            robust=decision['policy']=='rcdr')
        return rebuilt == decision
    except (KeyError, TypeError, ValueError):
        return False
