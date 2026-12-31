"""Account-bound, DB-only evidence for Core's portfolio downside budget."""

from datetime import UTC, datetime
from decimal import Decimal

from pydantic import ValidationError
from sqlalchemy import and_, or_, select
from sqlalchemy.orm import selectinload, undefer

from app.models.runtime import BrokerOrder, BrokerOrderEvent, ExecutionFill, ExecutionPlan, ExecutionPlanItem, ExecutionPosition, FifoInventoryIsolation
from app.services.broker_order_state import CAPITAL_RESERVING_ORDER_STATUSES
from app.services.execution_account_route import configured_kis_account_reference, is_unspecified_kis_account_reference
from app.services.execution_semantics import is_canonical_krx_short_code
from app.services.execution_jobs import (
    BROKER_ORDER_RETRY_JOB_TYPE, CLAIMABLE_PLAN_ITEM_STATUSES_BY_JOB_TYPE, NEXT_OPEN_BUY_JOB_TYPE,
)
from app.services.portfolio_risk import (
    PortfolioPositionScope, _active_stop_items, _load_positions,
    _plan_item_position_scope_classification, _stop_metadata_from_items,
)
from app.services.position_identity import PositionIdentityConflictError, build_position_identity
from app.services.runtime_transitions import LIVE_WATCH_ENTRY_STATUSES

SCHEMA_VERSION = 'core_quantity_portfolio_risk_v1'
MAX_ROWS = 512
MAX_FILL_ROWS_PER_SYMBOL = 4096
ACTIVE_BUY_STATUSES = (
    LIVE_WATCH_ENTRY_STATUSES
    | CLAIMABLE_PLAN_ITEM_STATUSES_BY_JOB_TYPE[NEXT_OPEN_BUY_JOB_TYPE]
    | CLAIMABLE_PLAN_ITEM_STATUSES_BY_JOB_TYPE[BROKER_ORDER_RETRY_JOB_TYPE]
    | {'next_open_buy_dispatching', 'broker_order_retry_dispatching'}
)


class _UnprovenRisk(ValueError):
    pass


def _bounded(db, statement, maximum=None):
    maximum = MAX_ROWS if maximum is None else maximum
    rows = list(db.scalars(statement.limit(maximum + 1)))
    if len(rows) > maximum:
        raise _UnprovenRisk('portfolio_risk_row_limit_exceeded')
    return rows


def _positive(value):
    try:
        number = Decimal(str(value))
    except ArithmeticError:
        raise _UnprovenRisk('invalid_risk_price') from None
    if not number.is_finite() or number <= 0:
        raise _UnprovenRisk('invalid_risk_price')
    return number


def _positions(*, settings, db, scope, now, ledger_holdings: dict[str, int] | None = None):
    from app.services.monitoring import _post_entry_family_inventories, _resolve_sell_quantity

    _bounded(db, select(ExecutionPosition.id).where(
        ExecutionPosition.mode == settings.runtime_mode, ExecutionPosition.provider == scope.identity.provider,
        ExecutionPosition.account_scope == scope.identity.account_scope, ExecutionPosition.exchange == 'KRX',
    ))
    positions = _load_positions(settings=settings, db=db, position_scope=scope)
    held = []
    for position in positions:
        if not is_canonical_krx_short_code(position.symbol):
            raise _UnprovenRisk('invalid_position_symbol')
        quantity = Decimal(position.quantity)
        if not quantity.is_finite() or quantity < 0 or quantity != quantity.to_integral_value():
            raise _UnprovenRisk('invalid_position_quantity')
        if position.base_quantity is not None and Decimal(position.base_quantity) != quantity:
            raise _UnprovenRisk('position_quantity_conflict')
        if quantity:
            raw = position.raw_payload
            if raw is not None and not isinstance(raw, dict):
                raise _UnprovenRisk('position_metadata_unproven')
            context = (raw or {}).get('_position_sync')
            if context is not None and not isinstance(context, dict):
                raise _UnprovenRisk('position_metadata_unproven')
            context = context or {}
            if context.get('manual_review_required') or context.get('monitoring_eligible') is False:
                raise _UnprovenRisk('position_monitoring_unproven')
            if ledger_holdings and ledger_holdings.get(position.symbol) == quantity:
                continue
            held.append(position)
    if not held:
        return []
    _bounded(db, select(FifoInventoryIsolation.id).where(
        FifoInventoryIsolation.mode == settings.runtime_mode, FifoInventoryIsolation.isolated_through_at <= now,
    ), MAX_FILL_ROWS_PER_SYMBOL)
    # Bound and validate the same rows, across all held symbols and all entry dates.
    held_symbols = {position.symbol for position in held}
    items = _bounded(
        db,
        _active_stop_items(settings)
        .where(ExecutionPlanItem.symbol.in_(held_symbols))
        .options(undefer(ExecutionPlanItem.risk_context)),
    )
    stops, stop_scope = _stop_metadata_from_items(settings=settings, position_scope=scope, items=items)
    if stop_scope['status'] != 'ok':
        raise _UnprovenRisk('stop_scope_unproven')
    result = []
    for position in held:
        _bounded(db, select(ExecutionFill.id).join(BrokerOrder).where(
            BrokerOrder.mode == settings.runtime_mode, BrokerOrder.broker_name == 'kis',
            ExecutionFill.symbol == position.symbol, ExecutionFill.filled_at <= now,
        ), MAX_FILL_ROWS_PER_SYMBOL)
        inventories, _ = _post_entry_family_inventories(
            settings=settings, db=db, symbol=position.symbol, position_quantity=position.quantity, through=now,
            exit_position=position, risk_evidence_only=True,
        )
        if not inventories or sum(row.remaining_quantity for row in inventories) != position.quantity:
            raise _UnprovenRisk('holding_family_inventory_unproven')
        families = []
        for inventory in inventories:
            matches = [row for row in stops.get(position.symbol, []) if row.family_key == inventory.entry_family_key]
            if len(matches) != 1 or position.symbol in stop_scope['ambiguous_family_symbols']:
                raise _UnprovenRisk('holding_stop_unproven')
            if _resolve_sell_quantity(item=matches[0].item, remaining_quantity=inventory.remaining_quantity) != inventory.remaining_quantity:
                raise _UnprovenRisk('holding_stop_coverage_incomplete')
            executable_stop = _positive(matches[0].item.trigger_price)
            if _positive(matches[0].stop_price) != executable_stop:
                raise _UnprovenRisk('holding_stop_price_conflict')
            family = {
                'entry_family_key': inventory.entry_family_key, 'held_quantity': inventory.remaining_quantity,
                'stop_loss_price': str(executable_stop),
            }
            if (inventory.entry_item.status == 'manual_review_required'
                    and inventory.first_buy_fill.payload.get('fill_time_precision') == 'observed_upper_bound'):
                # No stop credit when only ownership is proven. Older consumers
                # will reject the null stop and freeze increases.
                family.update(risk_basis='quarantined_full_mark', stop_loss_price=None,
                              protective_stop_price=str(executable_stop))
            families.append(family)
        result.append({'symbol': position.symbol, 'quantity': position.quantity, 'families': families})
    return result


def _commitments(*, settings, db, scope, now):
    from app.services.core_buy_authority import core_buy_authority_block_reason
    from app.services.core_quantity import (
        _quantity_policy, core_entry_price_ceiling, core_price_contract_level, core_quantity_policy_matches,
        core_quantity_state, is_core_sized,
    )
    from app.services.monitoring import _kis_order_scope_classification

    pending = _bounded(db, select(BrokerOrder).where(
        BrokerOrder.mode == settings.runtime_mode, BrokerOrder.broker_name == 'kis',
        BrokerOrder.side == 'buy', BrokerOrder.status.in_(CAPITAL_RESERVING_ORDER_STATUSES),
    ).options(selectinload(BrokerOrder.plan_item)))
    pending_ids = set()
    for order in pending:
        classification, exchange = _kis_order_scope_classification(settings=settings, order=order)
        if classification == 'foreign' or exchange and exchange not in {'KRX', 'KOSPI', 'KOSDAQ', 'KONEX'}:
            continue
        if classification != 'active':
            raise _UnprovenRisk('pending_buy_scope_unproven')
        if order.plan_item is None or not is_core_sized(order.plan_item.quantity_policy):
            raise _UnprovenRisk('pending_buy_risk_unproven')
        pending_ids.add(order.execution_plan_item_id)

    active = (ExecutionPlan.status == 'accepted') & ExecutionPlanItem.status.in_(ACTIVE_BUY_STATUSES)
    items = _bounded(db, select(ExecutionPlanItem).join(ExecutionPlan).where(
        ExecutionPlan.mode == settings.runtime_mode, ExecutionPlanItem.side == 'buy',
        or_(ExecutionPlanItem.provider.in_(['kis', '']), ExecutionPlanItem.provider.is_(None)),
        active | ExecutionPlanItem.id.in_(pending_ids),
    ).options(selectinload(ExecutionPlanItem.plan).undefer(ExecutionPlan.raw_payload)))
    result = []
    covered_ids = set()
    for item in items:
        classification = _plan_item_position_scope_classification(settings=settings, item=item, position_scope=scope)
        if classification == 'foreign':
            if item.id in pending_ids:
                raise _UnprovenRisk('pending_buy_item_scope_conflict')
            continue
        if classification != 'active':
            raise _UnprovenRisk('buy_scope_unproven')
        if not is_canonical_krx_short_code(item.symbol) or not item.source_plan_item_id:
            raise _UnprovenRisk('invalid_buy_identity')
        if not is_core_sized(item.quantity_policy):
            raise _UnprovenRisk('legacy_buy_authority_unproven')
        policy = _quantity_policy(item.quantity_policy)
        is_live = (
            item.plan.status == 'accepted' and item.status in ACTIVE_BUY_STATUSES
            and policy.calculated_at <= now < policy.valid_until
        )
        if not is_live and item.id not in pending_ids:
            continue
        raw = item.plan.raw_payload
        if not isinstance(raw, dict) or not isinstance(raw.get('items'), list):
            raise _UnprovenRisk('buy_price_contract_unproven')
        if any(not isinstance(row, dict) for row in raw['items']):
            raise _UnprovenRisk('buy_price_contract_unproven')
        originals = [row for row in raw['items'] if row.get('core_item_key') == item.source_plan_item_id]
        if len(originals) != 1 or not core_quantity_policy_matches(raw_policy=originals[0].get('quantity_policy'), item=item):
            raise _UnprovenRisk('buy_price_contract_unproven')
        sibling_sell_ids = select(ExecutionPlanItem.id).where(
            ExecutionPlanItem.execution_plan_id == item.execution_plan_id, ExecutionPlanItem.side == 'sell',
        )
        _bounded(db, sibling_sell_ids)
        related_orders = select(BrokerOrder.id).where(
            BrokerOrder.mode == settings.runtime_mode,
            or_(
                and_(BrokerOrder.execution_plan_item_id == item.id, BrokerOrder.side == 'buy'),
                and_(BrokerOrder.execution_plan_item_id.in_(sibling_sell_ids), BrokerOrder.side == 'sell'),
            ),
        )
        _bounded(db, related_orders, MAX_FILL_ROWS_PER_SYMBOL)
        _bounded(db, select(ExecutionFill.id).where(
            ExecutionFill.broker_order_pk.in_(related_orders),
        ), MAX_FILL_ROWS_PER_SYMBOL)
        # The shared quantity helper also reads linked SELL history when checking closure.
        _bounded(db, select(BrokerOrderEvent.id).where(
            BrokerOrderEvent.broker_order_pk.in_(related_orders),
        ), MAX_FILL_ROWS_PER_SYMBOL)
        state = core_quantity_state(db=db, item=item)
        if state['submission_uncertain']:
            raise _UnprovenRisk('buy_submission_uncertain')
        unsubmitted = state['remaining_quantity'] if is_live and not state['entry_closed'] else 0
        if unsubmitted and core_buy_authority_block_reason(settings=settings, db=db, plan_item=item, now=now):
            unsubmitted = 0
        covered_ids.add(item.id)
        if not state['open_quantity'] and not unsubmitted:
            continue
        price = _positive(core_entry_price_ceiling(item))
        stop = _positive(core_price_contract_level(item, 'stop_sell'))
        if stop >= price:
            raise _UnprovenRisk('invalid_commitment_stop')
        raw_distance = policy.sizing_inputs.get('risk_distance')
        distance = max(price - stop, _positive(raw_distance)) if raw_distance is not None else price - stop
        result.append({
            'commitment_key': 'core:' + item.id, 'execution_plan_id': item.execution_plan_id,
            'external_plan_id': item.plan.external_plan_id, 'core_item_key': item.source_plan_item_id,
            'symbol': item.symbol, 'sizing_price': str(price), 'stop_loss_price': str(stop),
            'risk_distance': str(distance), 'filled_quantity': state['filled_quantity'],
            'open_quantity': state['open_quantity'], 'unsubmitted_quantity': unsubmitted,
        })
    if not pending_ids <= covered_ids:
        raise _UnprovenRisk('pending_buy_coverage_incomplete')
    return result


def portfolio_risk_unavailable(*, settings, now: datetime, reason: str) -> dict:
    return {
        'schema_version': SCHEMA_VERSION, 'status': 'unavailable',
        'as_of': now.astimezone(UTC).isoformat(),
        'account_reference': configured_kis_account_reference(settings),
        'reason': reason, 'positions': [], 'commitments': [],
    }


def build_core_quantity_portfolio_risk(*, settings, db, scope_available: bool, now: datetime) -> dict:
    result = portfolio_risk_unavailable(settings=settings, now=now, reason='account_scope_unavailable')
    if not scope_available or not result['account_reference'] or is_unspecified_kis_account_reference(result['account_reference']):
        return result
    try:
        scope = PortfolioPositionScope(
            identity=build_position_identity(settings=settings, provider='kis', exchange='KRX'),
            exchanges=('KRX',),
        )
        result['positions'] = _positions(settings=settings, db=db, scope=scope, now=now)
        result['commitments'] = _commitments(settings=settings, db=db, scope=scope, now=now)
    except PositionIdentityConflictError:
        return {**result, 'reason': 'position_scope_ambiguous'}
    except _UnprovenRisk as exc:
        return {**result, 'reason': str(exc)}
    except (ValidationError, ValueError, TypeError):
        return {**result, 'reason': 'portfolio_risk_input_unproven'}
    return {**result, 'status': 'complete', 'reason': None}
