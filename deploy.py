"""Script de deploy (pode rodar várias vezes): base de auditoria, work pool, limites de taxa,
deployments e Automation. Executado dentro da imagem dos workers."""
import asyncio
from datetime import timedelta

from prefect import flow
from prefect.automations import Automation, EventTrigger, Posture, ResourceSpecification, RunDeployment
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import (GlobalConcurrencyLimitCreate, GlobalConcurrencyLimitUpdate,
                                            WorkPoolCreate)
from prefect.exceptions import ObjectAlreadyExists, ObjectNotFound
from prefect.schedules import Cron

from calango import banco, config


async def preparar_servidor() -> None:
    async with get_client() as client:
        try:
            await client.read_work_pool(config.WORK_POOL)
        except ObjectNotFound:
            try:
                await client.create_work_pool(WorkPoolCreate(name=config.WORK_POOL, type="process"))
            except ObjectAlreadyExists:
                pass
        for nome, (limite, por_segundo) in config.LIMITES_TAXA.items():
            valores = dict(limit=limite, slot_decay_per_second=por_segundo)
            try:
                await client.read_global_concurrency_limit_by_name(name=nome)
            except ObjectNotFound:
                await client.create_global_concurrency_limit(
                    concurrency_limit=GlobalConcurrencyLimitCreate(name=nome, **valores))
            else:
                await client.update_global_concurrency_limit(
                    name=nome, concurrency_limit=GlobalConcurrencyLimitUpdate(**valores))


def implantar(entrypoint: str, nome: str, **opcoes):
    # source é a própria pasta da imagem (/opt/calango): o código vai dentro dos workers
    return flow.from_source(source=str(config.RAIZ), entrypoint=entrypoint).deploy(
        name=nome, work_pool_name=config.WORK_POOL, tags=["calango-agro"], **opcoes)


def recriar_automation(coleta_id, indenizacao_id) -> None:
    while True:  # remove a versão anterior para o script poder rodar várias vezes
        try:
            Automation.read(name=config.AUTOMATION).delete()
        except ValueError:
            break
    Automation(
        name=config.AUTOMATION,
        description="Dispara a indenização somente quando a coleta termina Completed.",
        trigger=EventTrigger(
            expect={"prefect.flow-run.Completed"},
            match=ResourceSpecification({"prefect.resource.id": "prefect.flow-run.*"}),
            match_related=ResourceSpecification({
                "prefect.resource.role": "deployment",
                "prefect.resource.id": f"prefect.deployment.{coleta_id}",
            }),
            for_each={"prefect.resource.id"},
            posture=Posture.Reactive,
            threshold=1,
            within=timedelta(0),
        ),
        actions=[RunDeployment(
            source="selected",
            deployment_id=indenizacao_id,
            parameters={"coleta_flow_run_id": {"__prefect_kind": "jinja", "template": "{{ flow_run.id }}"}},
        )],
    ).create()


def main() -> None:
    banco.criar_schema(config.RAIZ / "sql" / "schema.sql")
    asyncio.run(preparar_servidor())
    coleta_id = implantar(
        "flows/coleta.py:coleta_climatica", "diaria",
        schedules=[Cron(config.CRON_COLETA, timezone=config.FUSO)],
        concurrency_limit=1,
        description="Coleta climática diária às 06:00 (America/Sao_Paulo).",
    )
    indenizacao_id = implantar(
        "flows/indenizacao.py:indenizacao", "por-evento",
        description="Sem agendamento: disparada pela Automation após a coleta.",
    )
    recriar_automation(coleta_id, indenizacao_id)
    print("Deploy concluído: coleta-climatica/diaria, indenizacao/por-evento e Automation criadas.")


if __name__ == "__main__":
    main()
