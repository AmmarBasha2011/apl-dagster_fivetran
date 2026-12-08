"""مولّد تلقائياً — مكتبة dagster_fivetran لـ APL.

مكتبة dagster_fivetran للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية dagster_fivetran، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

DAGSTER_FIVETRAN_FUNCS = {
    "داجستير_فيفيتران_أنواع_فيفيتران_اوتبوت": "dagster_fivetran.types.FivetranOutput",
    "داجستير_فيفيتران_اسيت_ديفس_بويلد_فيفيتران_اسيتس": "dagster_fivetran.asset_defs.build_fivetran_assets",
    "داجستير_فيفيتران_اسيت_ديفس_بويلد_فيفيتران_اسيتس_ديفينيتيونس": "dagster_fivetran.asset_defs.build_fivetran_assets_definitions",
    "داجستير_فيفيتران_اسيت_ديفس_حمّل_اسيتس_فروم_فيفيتران_ينستانك": "dagster_fivetran.asset_defs.load_assets_from_fivetran_instance",
    "داجستير_فيفيتران_اسيت_ديفس_فيفيتران_كونيكتيون_ميتاداتا": "dagster_fivetran.asset_defs.FivetranConnectionMetadata",
    "داجستير_فيفيتران_اسيت_ديفس_فيفيتران_كونيكتيون_ميتاداتا_إلى_سيرياليزابل_ريبر": "dagster_fivetran.asset_defs.FivetranConnectionMetadata.to_serializable_repr",
    "داجستير_فيفيتران_اسيت_ديفس_فيفيتران_كونيكتيون_ميتاداتا_بويلد_اسيت_ديفن_ميتاداتا": "dagster_fivetran.asset_defs.FivetranConnectionMetadata.build_asset_defn_metadata",
    "داجستير_فيفيتران_اسيت_ديفس_فيفيتران_كونيكتيون_ميتاداتا_فروم_سيرياليزابل_ريبر": "dagster_fivetran.asset_defs.FivetranConnectionMetadata.from_serializable_repr",
    "داجستير_فيفيتران_اسيت_ديفس_فيفيتران_ينستانك_كاتشيبل_اسيتس_ديفينيتيون": "dagster_fivetran.asset_defs.FivetranInstanceCacheableAssetsDefinition",
    "داجستير_فيفيتران_اسيت_ديفس_فيفيتران_ينستانك_كاتشيبل_اسيتس_ديفينيتيون_بويلد_ديفينيتيونس": "dagster_fivetran.asset_defs.FivetranInstanceCacheableAssetsDefinition.build_definitions",
    "داجستير_فيفيتران_اسيت_ديفس_فيفيتران_ينستانك_كاتشيبل_اسيتس_ديفينيتيون_كومبوت_كاتشيبل_بيانات": "dagster_fivetran.asset_defs.FivetranInstanceCacheableAssetsDefinition.compute_cacheable_data",
    "داجستير_فيفيتران_اسيت_مزخرف_فيفيتران_اسيتس": "dagster_fivetran.asset_decorator.fivetran_assets",
    "داجستير_فيفيتران_ترانسلاتور_بويلد_فيفيتران_كونيكتور_تابل_بروبس": "dagster_fivetran.translator.build_fivetran_connector_table_props",
    "داجستير_فيفيتران_ترانسلاتور_داجستير_فيفيتران_ترانسلاتور": "dagster_fivetran.translator.DagsterFivetranTranslator",
    "داجستير_فيفيتران_ترانسلاتور_داجستير_فيفيتران_ترانسلاتور_جلب_اسيت_سبيك": "dagster_fivetran.translator.DagsterFivetranTranslator.get_asset_spec",
    "داجستير_فيفيتران_ترانسلاتور_فيفيتران_تابل": "dagster_fivetran.translator.FivetranTable",
    "داجستير_فيفيتران_ترانسلاتور_فيفيتران_ديستيناتيون": "dagster_fivetran.translator.FivetranDestination",
    "داجستير_فيفيتران_ترانسلاتور_فيفيتران_ستشيما": "dagster_fivetran.translator.FivetranSchema",
    "داجستير_فيفيتران_ترانسلاتور_فيفيتران_ستشيما_إعداد": "dagster_fivetran.translator.FivetranSchemaConfig",
    "داجستير_فيفيتران_ترانسلاتور_فيفيتران_كونيكتور": "dagster_fivetran.translator.FivetranConnector",
    "داجستير_فيفيتران_ترانسلاتور_فيفيتران_كونيكتور_تابل_بروبس": "dagster_fivetran.translator.FivetranConnectorTableProps",
    "داجستير_فيفيتران_ترانسلاتور_فيفيتران_كونيكتور_ستشيدول_نوع": "dagster_fivetran.translator.FivetranConnectorScheduleType",
    "داجستير_فيفيتران_ترانسلاتور_فيفيتران_كونيكتور_سيتوب_حالة_نوع": "dagster_fivetran.translator.FivetranConnectorSetupStateType",
    "داجستير_فيفيتران_ترانسلاتور_فيفيتران_ميتاداتا_ضبط": "dagster_fivetran.translator.FivetranMetadataSet",
    "داجستير_فيفيتران_ترانسلاتور_فيفيتران_ميتاداتا_ضبط_ناميسباك": "dagster_fivetran.translator.FivetranMetadataSet.namespace",
    "داجستير_فيفيتران_ترانسلاتور_فيفيتران_وركسباك_بيانات": "dagster_fivetran.translator.FivetranWorkspaceData",
    "داجستير_فيفيتران_ريساورسيس_حمّل_فيفيتران_اسيت_سبيكس": "dagster_fivetran.resources.load_fivetran_asset_specs",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_تزامن_إعداد": "dagster_fivetran.resources.FivetranSyncConfig",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك": "dagster_fivetran.resources.FivetranResource",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_بدء_تزامن": "dagster_fivetran.resources.FivetranResource.start_sync",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_بدء_ريسينك": "dagster_fivetran.resources.FivetranResource.start_resync",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_بول_تزامن": "dagster_fivetran.resources.FivetranResource.poll_sync",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_تزامن_اند_بول": "dagster_fivetran.resources.FivetranResource.sync_and_poll",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_جلب_ديستيناتيون_ديتيلس": "dagster_fivetran.resources.FivetranResource.get_destination_details",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_جلب_كونيكتور_تزامن_ستاتوس": "dagster_fivetran.resources.FivetranResource.get_connector_sync_status",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_جلب_كونيكتور_ديتيلس": "dagster_fivetran.resources.FivetranResource.get_connector_details",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_جلب_كونيكتور_ستشيما_إعداد": "dagster_fivetran.resources.FivetranResource.get_connector_schema_config",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_حدّث_ستشيدول_نوع": "dagster_fivetran.resources.FivetranResource.update_schedule_type",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_حدّث_كونيكتور": "dagster_fivetran.resources.FivetranResource.update_connector",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_ريسينك_اند_بول": "dagster_fivetran.resources.FivetranResource.resync_and_poll",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_سيتوب_فور_يكسيكوتيون": "dagster_fivetran.resources.FivetranResource.setup_for_execution",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_ماك_ريكويست": "dagster_fivetran.resources.FivetranResource.make_request",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_ماك_كونيكتور_ريكويست": "dagster_fivetran.resources.FivetranResource.make_connector_request",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت": "dagster_fivetran.resources.FivetranClient",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_بدء_تزامن": "dagster_fivetran.resources.FivetranClient.start_sync",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_بدء_ريسينك": "dagster_fivetran.resources.FivetranClient.start_resync",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_بول_تزامن": "dagster_fivetran.resources.FivetranClient.poll_sync",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_تزامن_اند_بول": "dagster_fivetran.resources.FivetranClient.sync_and_poll",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_جلب_جراوبس": "dagster_fivetran.resources.FivetranClient.get_groups",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_جلب_ديستيناتيون_ديتيلس": "dagster_fivetran.resources.FivetranClient.get_destination_details",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_جلب_ستشيما_إعداد_فور_كونيكتور": "dagster_fivetran.resources.FivetranClient.get_schema_config_for_connector",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_جلب_كولومنس_إعداد_فور_تابل": "dagster_fivetran.resources.FivetranClient.get_columns_config_for_table",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_جلب_كونيكتور_ديتيلس": "dagster_fivetran.resources.FivetranClient.get_connector_details",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_حدّث_ستشيدول_نوع_فور_كونيكتور": "dagster_fivetran.resources.FivetranClient.update_schedule_type_for_connector",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_ريسينك_اند_بول": "dagster_fivetran.resources.FivetranClient.resync_and_poll",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_قائمة_كونيكتورس_فور_جمّع": "dagster_fivetran.resources.FivetranClient.list_connectors_for_group",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك": "dagster_fivetran.resources.FivetranWorkspace",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك_تزامن_اند_بول": "dagster_fivetran.resources.FivetranWorkspace.sync_and_poll",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك_جلب_كلينت": "dagster_fivetran.resources.FivetranWorkspace.get_client",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك_جلب_ور_فيتش_وركسباك_بيانات": "dagster_fivetran.resources.FivetranWorkspace.get_or_fetch_workspace_data",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك_حمّل_اسيت_سبيكس": "dagster_fivetran.resources.FivetranWorkspace.load_asset_specs",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك_ديفس_لودير": "dagster_fivetran.resources.FivetranWorkspaceDefsLoader",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك_سنابشوت": "dagster_fivetran.resources.FivetranWorkspace.snapshot",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك_فيتش_فيفيتران_وركسباك_بيانات": "dagster_fivetran.resources.FivetranWorkspace.fetch_fivetran_workspace_data",
    "داجستير_فيفيتران_سينسور_بويلدير_بويلد_فيفيتران_بولينج_سينسور": "dagster_fivetran.sensor_builder.build_fivetran_polling_sensor",
    "داجستير_فيفيتران_سينسور_بويلدير_تشيك_كونيكتور_تزامن": "dagster_fivetran.sensor_builder.check_connector_sync",
    "داجستير_فيفيتران_سينسور_بويلدير_فيفيتران_بولينج_سينسور_كورسور": "dagster_fivetran.sensor_builder.FivetranPollingSensorCursor",
    "داجستير_فيفيتران_سينسور_بويلدير_كونيكتور_تزامن_نتيجة": "dagster_fivetran.sensor_builder.ConnectorSyncResult",
    "داجستير_فيفيتران_فيفيتران_يفينت_مكرر_فيفيتران_يفينت_مكرر": "dagster_fivetran.fivetran_event_iterator.FivetranEventIterator",
    "داجستير_فيفيتران_فيفيتران_يفينت_مكرر_فيفيتران_يفينت_مكرر_فيتش_كولومن_ميتاداتا": "dagster_fivetran.fivetran_event_iterator.FivetranEventIterator.fetch_column_metadata",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_سكافولدير_فيفيتران_اكاونت_كومبونينت_سكافولدير": "dagster_fivetran.components.workspace_component.scaffolder.FivetranAccountComponentScaffolder",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_سكافولدير_فيفيتران_اكاونت_كومبونينت_سكافولدير_جلب_سكافولد_بارامس": "dagster_fivetran.components.workspace_component.scaffolder.FivetranAccountComponentScaffolder.get_scaffold_params",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_سكافولدير_فيفيتران_اكاونت_كومبونينت_سكافولدير_سكافولد": "dagster_fivetran.components.workspace_component.scaffolder.FivetranAccountComponentScaffolder.scaffold",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_سكافولدير_فيفيتران_سكافولدير_بارامس": "dagster_fivetran.components.workspace_component.scaffolder.FivetranScaffolderParams",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_ريسولف_كونيكتور_سيليكتور": "dagster_fivetran.components.workspace_component.component.resolve_connector_selector",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_اكاونت_كومبونينت": "dagster_fivetran.components.workspace_component.component.FivetranAccountComponent",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_اكاونت_كومبونينت_اكتب_حالة_إلى_مسار": "dagster_fivetran.components.workspace_component.component.FivetranAccountComponent.write_state_to_path",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_اكاونت_كومبونينت_بويلد_ديفس_فروم_حالة": "dagster_fivetran.components.workspace_component.component.FivetranAccountComponent.build_defs_from_state",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_اكاونت_كومبونينت_ترانسلاتور": "dagster_fivetran.components.workspace_component.component.FivetranAccountComponent.translator",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_اكاونت_كومبونينت_جلب_اسيت_سبيك": "dagster_fivetran.components.workspace_component.component.FivetranAccountComponent.get_asset_spec",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_اكاونت_كومبونينت_وركسباك_ريساورك": "dagster_fivetran.components.workspace_component.component.FivetranAccountComponent.workspace_resource",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_اكاونت_كومبونينت_يكسيكوت": "dagster_fivetran.components.workspace_component.component.FivetranAccountComponent.execute",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_كومبونينت_ترانسلاتور": "dagster_fivetran.components.workspace_component.component.FivetranComponentTranslator",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_كومبونينت_ترانسلاتور_جلب_اسيت_سبيك": "dagster_fivetran.components.workspace_component.component.FivetranComponentTranslator.get_asset_spec",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_كونيكتور_سيليكتور_حسب_اسم": "dagster_fivetran.components.workspace_component.component.FivetranConnectorSelectorByName",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_كونيكتور_سيليكتور_حسب_يد": "dagster_fivetran.components.workspace_component.component.FivetranConnectorSelectorById",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_وركسباك_موديل": "dagster_fivetran.components.workspace_component.component.FivetranWorkspaceModel",
    "داجستير_فيفيتران_ماناجيد_أنواع_فيفيتران_ديستيناتيون": "dagster_fivetran.managed.types.FivetranDestination",
    "داجستير_فيفيتران_ماناجيد_أنواع_فيفيتران_ديستيناتيون_موست_بي_ريكريتيد": "dagster_fivetran.managed.types.FivetranDestination.must_be_recreated",
    "داجستير_فيفيتران_ماناجيد_أنواع_فيفيتران_كونيكتور": "dagster_fivetran.managed.types.FivetranConnector",
    "داجستير_فيفيتران_ماناجيد_أنواع_فيفيتران_كونيكتور_موست_بي_ريكريتيد": "dagster_fivetran.managed.types.FivetranConnector.must_be_recreated",
    "داجستير_فيفيتران_ماناجيد_أنواع_ينيتياليزيد_فيفيتران_ديستيناتيون": "dagster_fivetran.managed.types.InitializedFivetranDestination",
    "داجستير_فيفيتران_ماناجيد_أنواع_ينيتياليزيد_فيفيتران_ديستيناتيون_فروم_ابي_جسون": "dagster_fivetran.managed.types.InitializedFivetranDestination.from_api_json",
    "داجستير_فيفيتران_ماناجيد_أنواع_ينيتياليزيد_فيفيتران_كونيكتور": "dagster_fivetran.managed.types.InitializedFivetranConnector",
    "داجستير_فيفيتران_ماناجيد_أنواع_ينيتياليزيد_فيفيتران_كونيكتور_فروم_ابي_جسون": "dagster_fivetran.managed.types.InitializedFivetranConnector.from_api_json",
    "داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_جلب_كونيكتورس_فور_جمّع": "dagster_fivetran.managed.reconciliation.get_connectors_for_group",
    "داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_ديف_ديستيناتيونس": "dagster_fivetran.managed.reconciliation.diff_destinations",
    "داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_ديف_كونيكتورس": "dagster_fivetran.managed.reconciliation.diff_connectors",
    "داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_ريكونسيل_إعداد": "dagster_fivetran.managed.reconciliation.reconcile_config",
    "داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_ريكونسيل_ديستيناتيونس": "dagster_fivetran.managed.reconciliation.reconcile_destinations",
    "داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_ريكونسيل_كونيكتورس": "dagster_fivetran.managed.reconciliation.reconcile_connectors",
    "داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_فيفيتران_ماناجيد_يليمينت_ريكونسيلير": "dagster_fivetran.managed.reconciliation.FivetranManagedElementReconciler",
    "داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_فيفيتران_ماناجيد_يليمينت_ريكونسيلير_ابلي": "dagster_fivetran.managed.reconciliation.FivetranManagedElementReconciler.apply",
    "داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_فيفيتران_ماناجيد_يليمينت_ريكونسيلير_تشيك": "dagster_fivetran.managed.reconciliation.FivetranManagedElementReconciler.check",
    "داجستير_فيفيتران_وبس_تزامن_إعداد": "dagster_fivetran.ops.SyncConfig",
    "داجستير_فيفيتران_وبس_فيفيتران_ريسينك_إعداد": "dagster_fivetran.ops.FivetranResyncConfig",
    "داجستير_فيفيتران_وتيلس_جلب_ترانسلاتور_فروم_فيفيتران_اسيتس": "dagster_fivetran.utils.get_translator_from_fivetran_assets",
    "داجستير_فيفيتران_وتيلس_جلب_فيفيتران_كونيكتور_تابل_اسم": "dagster_fivetran.utils.get_fivetran_connector_table_name",
    "داجستير_فيفيتران_وتيلس_جلب_فيفيتران_كونيكتور_ورل": "dagster_fivetran.utils.get_fivetran_connector_url",
    "داجستير_فيفيتران_وتيلس_جلب_فيفيتران_لوجس_ورل": "dagster_fivetran.utils.get_fivetran_logs_url",
    "داجستير_فيفيتران_وتيلس_جلب_كولومن_ستشيما_فور_كولومنس": "dagster_fivetran.utils.get_column_schema_for_columns",
    "داجستير_فيفيتران_وتيلس_جينيرات_ماتيرياليزاتيونس": "dagster_fivetran.utils.generate_materializations",
    "داجستير_فيفيتران_وتيلس_ميتاداتا_فور_تابل": "dagster_fivetran.utils.metadata_for_table",
}

DAGSTER_FIVETRAN_CONSTS = {
    "داجستير_فيفيتران_اسيت_ديفس_افتراضي_MAX_ثريدبول_وركيرس": "dagster_fivetran.asset_defs.DEFAULT_MAX_THREADPOOL_WORKERS",
    "داجستير_فيفيتران_اسيت_ديفس_افتراضي_POLL_ينتيرفال": "dagster_fivetran.asset_defs.DEFAULT_POLL_INTERVAL",
    "داجستير_فيفيتران_ترانسلاتور_MIN_TIME_STR": "dagster_fivetran.translator.MIN_TIME_STR",
    "داجستير_فيفيتران_ترانسلاتور_فيفيتران_كونيكتور_ستشيدول_نوع_AUTO": "dagster_fivetran.translator.FivetranConnectorScheduleType.AUTO",
    "داجستير_فيفيتران_ترانسلاتور_فيفيتران_كونيكتور_ستشيدول_نوع_مانوال": "dagster_fivetran.translator.FivetranConnectorScheduleType.MANUAL",
    "داجستير_فيفيتران_ريساورسيس_افتراضي_POLL_ينتيرفال": "dagster_fivetran.resources.DEFAULT_POLL_INTERVAL",
    "داجستير_فيفيتران_ريساورسيس_داجستير_فيفيتران_LIST_كونيكتيونس_FOR_GROUP_ينديفيدوال_ريكويست_LIMIT": "dagster_fivetran.resources.DAGSTER_FIVETRAN_LIST_CONNECTIONS_FOR_GROUP_INDIVIDUAL_REQUEST_LIMIT",
    "داجستير_فيفيتران_ريساورسيس_داجستير_فيفيتران_ترانسلاتور_ميتاداتا_KEY": "dagster_fivetran.resources.DAGSTER_FIVETRAN_TRANSLATOR_METADATA_KEY",
    "داجستير_فيفيتران_ريساورسيس_ديسابل_ستشيدول_ON_تريجير_ديسكريبتيون": "dagster_fivetran.resources.DISABLE_SCHEDULE_ON_TRIGGER_DESCRIPTION",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_API_BASE": "dagster_fivetran.resources.FIVETRAN_API_BASE",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_API_فيرسيون": "dagster_fivetran.resources.FIVETRAN_API_VERSION",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_API_فيرسيون_PATH": "dagster_fivetran.resources.FIVETRAN_API_VERSION_PATH",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_QUOTA_ريستشيدول_MAX_ريتريس": "dagster_fivetran.resources.FIVETRAN_QUOTA_RESCHEDULE_MAX_RETRIES",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_ريكونستروكتيون_ميتاداتا_KEY_بريفيكس": "dagster_fivetran.resources.FIVETRAN_RECONSTRUCTION_METADATA_KEY_PREFIX",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_سنابشوت_ENV_VAR_NAME": "dagster_fivetran.resources.FIVETRAN_SNAPSHOT_ENV_VAR_NAME",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كونيكتور_PATH": "dagster_fivetran.resources.FIVETRAN_CONNECTOR_PATH",
    "داجستير_فيفيتران_ريساورسيس_فيفيتران_كونيكتور_يندبوينت": "dagster_fivetran.resources.FIVETRAN_CONNECTOR_ENDPOINT",
    "داجستير_فيفيتران_سينسور_بويلدير_MAIN_LOOP_مهلة_ثوانٍ": "dagster_fivetran.sensor_builder.MAIN_LOOP_TIMEOUT_SECONDS",
    "داجستير_فيفيتران_سينسور_بويلدير_START_لوكباك_ثوانٍ": "dagster_fivetran.sensor_builder.START_LOOKBACK_SECONDS",
    "داجستير_فيفيتران_سينسور_بويلدير_افتراضي_سينسور_GRPC_مهلة": "dagster_fivetran.sensor_builder.DEFAULT_SENSOR_GRPC_TIMEOUT",
    "داجستير_فيفيتران_سينسور_بويلدير_افتراضي_فيفيتران_سينسور_ينتيرفال_ثوانٍ": "dagster_fivetran.sensor_builder.DEFAULT_FIVETRAN_SENSOR_INTERVAL_SECONDS",
    "داجستير_فيفيتران_فيفيتران_يفينت_مكرر_TYPE_تشيكينج": "dagster_fivetran.fivetran_event_iterator.TYPE_CHECKING",
    "داجستير_فيفيتران_فيفيتران_يفينت_مكرر_افتراضي_MAX_ثريدبول_وركيرس": "dagster_fivetran.fivetran_event_iterator.DEFAULT_MAX_THREADPOOL_WORKERS",
    "داجستير_فيفيتران_كلي_فيفيتران_ريكونستروكتيون_ميتاداتا_KEY_بريفيكس": "dagster_fivetran.cli.FIVETRAN_RECONSTRUCTION_METADATA_KEY_PREFIX",
    "داجستير_فيفيتران_كلي_فيفيتران_سنابشوت_ENV_VAR_NAME": "dagster_fivetran.cli.FIVETRAN_SNAPSHOT_ENV_VAR_NAME",
    "داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_داجستير_فيفيتران_ترانسلاتور_ميتاداتا_KEY": "dagster_fivetran.components.workspace_component.component.DAGSTER_FIVETRAN_TRANSLATOR_METADATA_KEY",
    "داجستير_فيفيتران_كونستانتس_فيفيتران_ريكونستروكتيون_ميتاداتا_KEY_بريفيكس": "dagster_fivetran.constants.FIVETRAN_RECONSTRUCTION_METADATA_KEY_PREFIX",
    "داجستير_فيفيتران_كونستانتس_فيفيتران_سنابشوت_ENV_VAR_NAME": "dagster_fivetran.constants.FIVETRAN_SNAPSHOT_ENV_VAR_NAME",
    "داجستير_فيفيتران_ماناجيد_أنواع_ماناجيد_يليمينتس_ديبريكاتيون_MSG": "dagster_fivetran.managed.types.MANAGED_ELEMENTS_DEPRECATION_MSG",
    "داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_فيفيتران_سيكريت_MASK": "dagster_fivetran.managed.reconciliation.FIVETRAN_SECRET_MASK",
    "داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_ماناجيد_يليمينتس_ديبريكاتيون_MSG": "dagster_fivetran.managed.reconciliation.MANAGED_ELEMENTS_DEPRECATION_MSG",
    "داجستير_فيفيتران_وبس_افتراضي_POLL_ينتيرفال": "dagster_fivetran.ops.DEFAULT_POLL_INTERVAL",
    "داجستير_فيفيتران_وبس_كومبوت_KIND_TAG": "dagster_fivetran.ops.COMPUTE_KIND_TAG",
    "داجستير_فيفيتران_وتيلس_TYPE_تشيكينج": "dagster_fivetran.utils.TYPE_CHECKING",
    "داجستير_فيفيتران_وتيلس_داجستير_فيفيتران_ترانسلاتور_ميتاداتا_KEY": "dagster_fivetran.utils.DAGSTER_FIVETRAN_TRANSLATOR_METADATA_KEY",
}

IMPORT_MODULES = ['dagster_fivetran', 'dagster_fivetran.asset_decorator', 'dagster_fivetran.asset_defs', 'dagster_fivetran.cli', 'dagster_fivetran.components.workspace_component.component', 'dagster_fivetran.components.workspace_component.scaffolder', 'dagster_fivetran.constants', 'dagster_fivetran.fivetran_event_iterator', 'dagster_fivetran.managed.reconciliation', 'dagster_fivetran.managed.types', 'dagster_fivetran.ops', 'dagster_fivetran.resources', 'dagster_fivetran.sensor_builder', 'dagster_fivetran.translator', 'dagster_fivetran.types', 'dagster_fivetran.utils']
IMPORT_CHECK = r"(?<![\w.])(?:dagster_fivetran)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

DAGSTER_FIVETRAN_HELP = [
    "# dagster_fivetran - مكتبة dagster_fivetran للغة APL",
]

_DAGSTER_FIVETRAN_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _dagster_fivetran_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in DAGSTER_FIVETRAN_CONSTS:
        return DAGSTER_FIVETRAN_CONSTS[word]
    if word in DAGSTER_FIVETRAN_FUNCS:
        return DAGSTER_FIVETRAN_FUNCS[word] + (open_paren or "")
    return match.group(0)


def DAGSTER_FIVETRAN_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _DAGSTER_FIVETRAN_TOKEN.sub(_dagster_fivetran_replace, text)
