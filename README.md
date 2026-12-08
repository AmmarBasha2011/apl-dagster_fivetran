# مكتبة dagster_fivetran للغة APL

مكتبة dagster_fivetran للغة APL. كلمات عربية للغة APL تلف حزمة Python الحقيقية `dagster_fivetran`.

## التثبيت

```
عمار مكتبة تحميل dagster_fivetran
```

أو من داخل مشروعك:

```apl
استورد dagster_fivetran
```

## الاستخدام

المكتبة بتلف حزمة Python اسمها `dagster_fivetran`، فلازم تكون متسطبة:

```
pip install dagster-fivetran
```

## الكلمات اللي بتضيفها

**148 عنصراً عربياً** (الدوال: 113، الثوابت: 35).

| الكلمة | تقابل في Python | النوع |
|---|---|---|
| `داجستير_فيفيتران_أنواع_فيفيتران_اوتبوت` | `dagster_fivetran.types.FivetranOutput` | دالة |
| `داجستير_فيفيتران_اسيت_ديفس_بويلد_فيفيتران_اسيتس` | `dagster_fivetran.asset_defs.build_fivetran_assets` | دالة |
| `داجستير_فيفيتران_اسيت_ديفس_بويلد_فيفيتران_اسيتس_ديفينيتيونس` | `dagster_fivetran.asset_defs.build_fivetran_assets_definitions` | دالة |
| `داجستير_فيفيتران_اسيت_ديفس_حمّل_اسيتس_فروم_فيفيتران_ينستانك` | `dagster_fivetran.asset_defs.load_assets_from_fivetran_instance` | دالة |
| `داجستير_فيفيتران_اسيت_ديفس_فيفيتران_كونيكتيون_ميتاداتا` | `dagster_fivetran.asset_defs.FivetranConnectionMetadata` | دالة |
| `داجستير_فيفيتران_اسيت_ديفس_فيفيتران_كونيكتيون_ميتاداتا_إلى_سيرياليزابل_ريبر` | `dagster_fivetran.asset_defs.FivetranConnectionMetadata.to_serializable_repr` | دالة |
| `داجستير_فيفيتران_اسيت_ديفس_فيفيتران_كونيكتيون_ميتاداتا_بويلد_اسيت_ديفن_ميتاداتا` | `dagster_fivetran.asset_defs.FivetranConnectionMetadata.build_asset_defn_metadata` | دالة |
| `داجستير_فيفيتران_اسيت_ديفس_فيفيتران_كونيكتيون_ميتاداتا_فروم_سيرياليزابل_ريبر` | `dagster_fivetran.asset_defs.FivetranConnectionMetadata.from_serializable_repr` | دالة |
| `داجستير_فيفيتران_اسيت_ديفس_فيفيتران_ينستانك_كاتشيبل_اسيتس_ديفينيتيون` | `dagster_fivetran.asset_defs.FivetranInstanceCacheableAssetsDefinition` | دالة |
| `داجستير_فيفيتران_اسيت_ديفس_فيفيتران_ينستانك_كاتشيبل_اسيتس_ديفينيتيون_بويلد_ديفينيتيونس` | `dagster_fivetran.asset_defs.FivetranInstanceCacheableAssetsDefinition.build_definitions` | دالة |
| `داجستير_فيفيتران_اسيت_ديفس_فيفيتران_ينستانك_كاتشيبل_اسيتس_ديفينيتيون_كومبوت_كاتشيبل_بيانات` | `dagster_fivetran.asset_defs.FivetranInstanceCacheableAssetsDefinition.compute_cacheable_data` | دالة |
| `داجستير_فيفيتران_اسيت_مزخرف_فيفيتران_اسيتس` | `dagster_fivetran.asset_decorator.fivetran_assets` | دالة |
| `داجستير_فيفيتران_ترانسلاتور_بويلد_فيفيتران_كونيكتور_تابل_بروبس` | `dagster_fivetran.translator.build_fivetran_connector_table_props` | دالة |
| `داجستير_فيفيتران_ترانسلاتور_داجستير_فيفيتران_ترانسلاتور` | `dagster_fivetran.translator.DagsterFivetranTranslator` | دالة |
| `داجستير_فيفيتران_ترانسلاتور_داجستير_فيفيتران_ترانسلاتور_جلب_اسيت_سبيك` | `dagster_fivetran.translator.DagsterFivetranTranslator.get_asset_spec` | دالة |
| `داجستير_فيفيتران_ترانسلاتور_فيفيتران_تابل` | `dagster_fivetran.translator.FivetranTable` | دالة |
| `داجستير_فيفيتران_ترانسلاتور_فيفيتران_ديستيناتيون` | `dagster_fivetran.translator.FivetranDestination` | دالة |
| `داجستير_فيفيتران_ترانسلاتور_فيفيتران_ستشيما` | `dagster_fivetran.translator.FivetranSchema` | دالة |
| `داجستير_فيفيتران_ترانسلاتور_فيفيتران_ستشيما_إعداد` | `dagster_fivetran.translator.FivetranSchemaConfig` | دالة |
| `داجستير_فيفيتران_ترانسلاتور_فيفيتران_كونيكتور` | `dagster_fivetran.translator.FivetranConnector` | دالة |
| `داجستير_فيفيتران_ترانسلاتور_فيفيتران_كونيكتور_تابل_بروبس` | `dagster_fivetran.translator.FivetranConnectorTableProps` | دالة |
| `داجستير_فيفيتران_ترانسلاتور_فيفيتران_كونيكتور_ستشيدول_نوع` | `dagster_fivetran.translator.FivetranConnectorScheduleType` | دالة |
| `داجستير_فيفيتران_ترانسلاتور_فيفيتران_كونيكتور_سيتوب_حالة_نوع` | `dagster_fivetran.translator.FivetranConnectorSetupStateType` | دالة |
| `داجستير_فيفيتران_ترانسلاتور_فيفيتران_ميتاداتا_ضبط` | `dagster_fivetran.translator.FivetranMetadataSet` | دالة |
| `داجستير_فيفيتران_ترانسلاتور_فيفيتران_ميتاداتا_ضبط_ناميسباك` | `dagster_fivetran.translator.FivetranMetadataSet.namespace` | دالة |
| `داجستير_فيفيتران_ترانسلاتور_فيفيتران_وركسباك_بيانات` | `dagster_fivetran.translator.FivetranWorkspaceData` | دالة |
| `داجستير_فيفيتران_ريساورسيس_حمّل_فيفيتران_اسيت_سبيكس` | `dagster_fivetran.resources.load_fivetran_asset_specs` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_تزامن_إعداد` | `dagster_fivetran.resources.FivetranSyncConfig` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك` | `dagster_fivetran.resources.FivetranResource` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_بدء_تزامن` | `dagster_fivetran.resources.FivetranResource.start_sync` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_بدء_ريسينك` | `dagster_fivetran.resources.FivetranResource.start_resync` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_بول_تزامن` | `dagster_fivetran.resources.FivetranResource.poll_sync` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_تزامن_اند_بول` | `dagster_fivetran.resources.FivetranResource.sync_and_poll` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_جلب_ديستيناتيون_ديتيلس` | `dagster_fivetran.resources.FivetranResource.get_destination_details` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_جلب_كونيكتور_تزامن_ستاتوس` | `dagster_fivetran.resources.FivetranResource.get_connector_sync_status` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_جلب_كونيكتور_ديتيلس` | `dagster_fivetran.resources.FivetranResource.get_connector_details` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_جلب_كونيكتور_ستشيما_إعداد` | `dagster_fivetran.resources.FivetranResource.get_connector_schema_config` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_حدّث_ستشيدول_نوع` | `dagster_fivetran.resources.FivetranResource.update_schedule_type` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_حدّث_كونيكتور` | `dagster_fivetran.resources.FivetranResource.update_connector` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_ريسينك_اند_بول` | `dagster_fivetran.resources.FivetranResource.resync_and_poll` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_سيتوب_فور_يكسيكوتيون` | `dagster_fivetran.resources.FivetranResource.setup_for_execution` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_ماك_ريكويست` | `dagster_fivetran.resources.FivetranResource.make_request` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريساورك_ماك_كونيكتور_ريكويست` | `dagster_fivetran.resources.FivetranResource.make_connector_request` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت` | `dagster_fivetran.resources.FivetranClient` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_بدء_تزامن` | `dagster_fivetran.resources.FivetranClient.start_sync` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_بدء_ريسينك` | `dagster_fivetran.resources.FivetranClient.start_resync` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_بول_تزامن` | `dagster_fivetran.resources.FivetranClient.poll_sync` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_تزامن_اند_بول` | `dagster_fivetran.resources.FivetranClient.sync_and_poll` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_جلب_جراوبس` | `dagster_fivetran.resources.FivetranClient.get_groups` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_جلب_ديستيناتيون_ديتيلس` | `dagster_fivetran.resources.FivetranClient.get_destination_details` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_جلب_ستشيما_إعداد_فور_كونيكتور` | `dagster_fivetran.resources.FivetranClient.get_schema_config_for_connector` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_جلب_كولومنس_إعداد_فور_تابل` | `dagster_fivetran.resources.FivetranClient.get_columns_config_for_table` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_جلب_كونيكتور_ديتيلس` | `dagster_fivetran.resources.FivetranClient.get_connector_details` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_حدّث_ستشيدول_نوع_فور_كونيكتور` | `dagster_fivetran.resources.FivetranClient.update_schedule_type_for_connector` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_ريسينك_اند_بول` | `dagster_fivetran.resources.FivetranClient.resync_and_poll` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كلينت_قائمة_كونيكتورس_فور_جمّع` | `dagster_fivetran.resources.FivetranClient.list_connectors_for_group` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك` | `dagster_fivetran.resources.FivetranWorkspace` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك_تزامن_اند_بول` | `dagster_fivetran.resources.FivetranWorkspace.sync_and_poll` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك_جلب_كلينت` | `dagster_fivetran.resources.FivetranWorkspace.get_client` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك_جلب_ور_فيتش_وركسباك_بيانات` | `dagster_fivetran.resources.FivetranWorkspace.get_or_fetch_workspace_data` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك_حمّل_اسيت_سبيكس` | `dagster_fivetran.resources.FivetranWorkspace.load_asset_specs` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك_ديفس_لودير` | `dagster_fivetran.resources.FivetranWorkspaceDefsLoader` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك_سنابشوت` | `dagster_fivetran.resources.FivetranWorkspace.snapshot` | دالة |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_وركسباك_فيتش_فيفيتران_وركسباك_بيانات` | `dagster_fivetran.resources.FivetranWorkspace.fetch_fivetran_workspace_data` | دالة |
| `داجستير_فيفيتران_سينسور_بويلدير_بويلد_فيفيتران_بولينج_سينسور` | `dagster_fivetran.sensor_builder.build_fivetran_polling_sensor` | دالة |
| `داجستير_فيفيتران_سينسور_بويلدير_تشيك_كونيكتور_تزامن` | `dagster_fivetran.sensor_builder.check_connector_sync` | دالة |
| `داجستير_فيفيتران_سينسور_بويلدير_فيفيتران_بولينج_سينسور_كورسور` | `dagster_fivetran.sensor_builder.FivetranPollingSensorCursor` | دالة |
| `داجستير_فيفيتران_سينسور_بويلدير_كونيكتور_تزامن_نتيجة` | `dagster_fivetran.sensor_builder.ConnectorSyncResult` | دالة |
| `داجستير_فيفيتران_فيفيتران_يفينت_مكرر_فيفيتران_يفينت_مكرر` | `dagster_fivetran.fivetran_event_iterator.FivetranEventIterator` | دالة |
| `داجستير_فيفيتران_فيفيتران_يفينت_مكرر_فيفيتران_يفينت_مكرر_فيتش_كولومن_ميتاداتا` | `dagster_fivetran.fivetran_event_iterator.FivetranEventIterator.fetch_column_metadata` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_سكافولدير_فيفيتران_اكاونت_كومبونينت_سكافولدير` | `dagster_fivetran.components.workspace_component.scaffolder.FivetranAccountComponentScaffolder` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_سكافولدير_فيفيتران_اكاونت_كومبونينت_سكافولدير_جلب_سكافولد_بارامس` | `dagster_fivetran.components.workspace_component.scaffolder.FivetranAccountComponentScaffolder.get_scaffold_params` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_سكافولدير_فيفيتران_اكاونت_كومبونينت_سكافولدير_سكافولد` | `dagster_fivetran.components.workspace_component.scaffolder.FivetranAccountComponentScaffolder.scaffold` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_سكافولدير_فيفيتران_سكافولدير_بارامس` | `dagster_fivetran.components.workspace_component.scaffolder.FivetranScaffolderParams` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_ريسولف_كونيكتور_سيليكتور` | `dagster_fivetran.components.workspace_component.component.resolve_connector_selector` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_اكاونت_كومبونينت` | `dagster_fivetran.components.workspace_component.component.FivetranAccountComponent` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_اكاونت_كومبونينت_اكتب_حالة_إلى_مسار` | `dagster_fivetran.components.workspace_component.component.FivetranAccountComponent.write_state_to_path` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_اكاونت_كومبونينت_بويلد_ديفس_فروم_حالة` | `dagster_fivetran.components.workspace_component.component.FivetranAccountComponent.build_defs_from_state` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_اكاونت_كومبونينت_ترانسلاتور` | `dagster_fivetran.components.workspace_component.component.FivetranAccountComponent.translator` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_اكاونت_كومبونينت_جلب_اسيت_سبيك` | `dagster_fivetran.components.workspace_component.component.FivetranAccountComponent.get_asset_spec` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_اكاونت_كومبونينت_وركسباك_ريساورك` | `dagster_fivetran.components.workspace_component.component.FivetranAccountComponent.workspace_resource` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_اكاونت_كومبونينت_يكسيكوت` | `dagster_fivetran.components.workspace_component.component.FivetranAccountComponent.execute` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_كومبونينت_ترانسلاتور` | `dagster_fivetran.components.workspace_component.component.FivetranComponentTranslator` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_كومبونينت_ترانسلاتور_جلب_اسيت_سبيك` | `dagster_fivetran.components.workspace_component.component.FivetranComponentTranslator.get_asset_spec` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_كونيكتور_سيليكتور_حسب_اسم` | `dagster_fivetran.components.workspace_component.component.FivetranConnectorSelectorByName` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_كونيكتور_سيليكتور_حسب_يد` | `dagster_fivetran.components.workspace_component.component.FivetranConnectorSelectorById` | دالة |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_فيفيتران_وركسباك_موديل` | `dagster_fivetran.components.workspace_component.component.FivetranWorkspaceModel` | دالة |
| `داجستير_فيفيتران_ماناجيد_أنواع_فيفيتران_ديستيناتيون` | `dagster_fivetran.managed.types.FivetranDestination` | دالة |
| `داجستير_فيفيتران_ماناجيد_أنواع_فيفيتران_ديستيناتيون_موست_بي_ريكريتيد` | `dagster_fivetran.managed.types.FivetranDestination.must_be_recreated` | دالة |
| `داجستير_فيفيتران_ماناجيد_أنواع_فيفيتران_كونيكتور` | `dagster_fivetran.managed.types.FivetranConnector` | دالة |
| `داجستير_فيفيتران_ماناجيد_أنواع_فيفيتران_كونيكتور_موست_بي_ريكريتيد` | `dagster_fivetran.managed.types.FivetranConnector.must_be_recreated` | دالة |
| `داجستير_فيفيتران_ماناجيد_أنواع_ينيتياليزيد_فيفيتران_ديستيناتيون` | `dagster_fivetran.managed.types.InitializedFivetranDestination` | دالة |
| `داجستير_فيفيتران_ماناجيد_أنواع_ينيتياليزيد_فيفيتران_ديستيناتيون_فروم_ابي_جسون` | `dagster_fivetran.managed.types.InitializedFivetranDestination.from_api_json` | دالة |
| `داجستير_فيفيتران_ماناجيد_أنواع_ينيتياليزيد_فيفيتران_كونيكتور` | `dagster_fivetran.managed.types.InitializedFivetranConnector` | دالة |
| `داجستير_فيفيتران_ماناجيد_أنواع_ينيتياليزيد_فيفيتران_كونيكتور_فروم_ابي_جسون` | `dagster_fivetran.managed.types.InitializedFivetranConnector.from_api_json` | دالة |
| `داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_جلب_كونيكتورس_فور_جمّع` | `dagster_fivetran.managed.reconciliation.get_connectors_for_group` | دالة |
| `داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_ديف_ديستيناتيونس` | `dagster_fivetran.managed.reconciliation.diff_destinations` | دالة |
| `داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_ديف_كونيكتورس` | `dagster_fivetran.managed.reconciliation.diff_connectors` | دالة |
| `داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_ريكونسيل_إعداد` | `dagster_fivetran.managed.reconciliation.reconcile_config` | دالة |
| `داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_ريكونسيل_ديستيناتيونس` | `dagster_fivetran.managed.reconciliation.reconcile_destinations` | دالة |
| `داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_ريكونسيل_كونيكتورس` | `dagster_fivetran.managed.reconciliation.reconcile_connectors` | دالة |
| `داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_فيفيتران_ماناجيد_يليمينت_ريكونسيلير` | `dagster_fivetran.managed.reconciliation.FivetranManagedElementReconciler` | دالة |
| `داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_فيفيتران_ماناجيد_يليمينت_ريكونسيلير_ابلي` | `dagster_fivetran.managed.reconciliation.FivetranManagedElementReconciler.apply` | دالة |
| `داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_فيفيتران_ماناجيد_يليمينت_ريكونسيلير_تشيك` | `dagster_fivetran.managed.reconciliation.FivetranManagedElementReconciler.check` | دالة |
| `داجستير_فيفيتران_وبس_تزامن_إعداد` | `dagster_fivetran.ops.SyncConfig` | دالة |
| `داجستير_فيفيتران_وبس_فيفيتران_ريسينك_إعداد` | `dagster_fivetran.ops.FivetranResyncConfig` | دالة |
| `داجستير_فيفيتران_وتيلس_جلب_ترانسلاتور_فروم_فيفيتران_اسيتس` | `dagster_fivetran.utils.get_translator_from_fivetran_assets` | دالة |
| `داجستير_فيفيتران_وتيلس_جلب_فيفيتران_كونيكتور_تابل_اسم` | `dagster_fivetran.utils.get_fivetran_connector_table_name` | دالة |
| `داجستير_فيفيتران_وتيلس_جلب_فيفيتران_كونيكتور_ورل` | `dagster_fivetran.utils.get_fivetran_connector_url` | دالة |
| `داجستير_فيفيتران_وتيلس_جلب_فيفيتران_لوجس_ورل` | `dagster_fivetran.utils.get_fivetran_logs_url` | دالة |
| `داجستير_فيفيتران_وتيلس_جلب_كولومن_ستشيما_فور_كولومنس` | `dagster_fivetran.utils.get_column_schema_for_columns` | دالة |
| `داجستير_فيفيتران_وتيلس_جينيرات_ماتيرياليزاتيونس` | `dagster_fivetran.utils.generate_materializations` | دالة |
| `داجستير_فيفيتران_وتيلس_ميتاداتا_فور_تابل` | `dagster_fivetran.utils.metadata_for_table` | دالة |
| `داجستير_فيفيتران_اسيت_ديفس_افتراضي_MAX_ثريدبول_وركيرس` | `dagster_fivetran.asset_defs.DEFAULT_MAX_THREADPOOL_WORKERS` | ثابت |
| `داجستير_فيفيتران_اسيت_ديفس_افتراضي_POLL_ينتيرفال` | `dagster_fivetran.asset_defs.DEFAULT_POLL_INTERVAL` | ثابت |
| `داجستير_فيفيتران_ترانسلاتور_MIN_TIME_STR` | `dagster_fivetran.translator.MIN_TIME_STR` | ثابت |
| `داجستير_فيفيتران_ترانسلاتور_فيفيتران_كونيكتور_ستشيدول_نوع_AUTO` | `dagster_fivetran.translator.FivetranConnectorScheduleType.AUTO` | ثابت |
| `داجستير_فيفيتران_ترانسلاتور_فيفيتران_كونيكتور_ستشيدول_نوع_مانوال` | `dagster_fivetran.translator.FivetranConnectorScheduleType.MANUAL` | ثابت |
| `داجستير_فيفيتران_ريساورسيس_افتراضي_POLL_ينتيرفال` | `dagster_fivetran.resources.DEFAULT_POLL_INTERVAL` | ثابت |
| `داجستير_فيفيتران_ريساورسيس_داجستير_فيفيتران_LIST_كونيكتيونس_FOR_GROUP_ينديفيدوال_ريكويست_LIMIT` | `dagster_fivetran.resources.DAGSTER_FIVETRAN_LIST_CONNECTIONS_FOR_GROUP_INDIVIDUAL_REQUEST_LIMIT` | ثابت |
| `داجستير_فيفيتران_ريساورسيس_داجستير_فيفيتران_ترانسلاتور_ميتاداتا_KEY` | `dagster_fivetran.resources.DAGSTER_FIVETRAN_TRANSLATOR_METADATA_KEY` | ثابت |
| `داجستير_فيفيتران_ريساورسيس_ديسابل_ستشيدول_ON_تريجير_ديسكريبتيون` | `dagster_fivetran.resources.DISABLE_SCHEDULE_ON_TRIGGER_DESCRIPTION` | ثابت |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_API_BASE` | `dagster_fivetran.resources.FIVETRAN_API_BASE` | ثابت |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_API_فيرسيون` | `dagster_fivetran.resources.FIVETRAN_API_VERSION` | ثابت |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_API_فيرسيون_PATH` | `dagster_fivetran.resources.FIVETRAN_API_VERSION_PATH` | ثابت |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_QUOTA_ريستشيدول_MAX_ريتريس` | `dagster_fivetran.resources.FIVETRAN_QUOTA_RESCHEDULE_MAX_RETRIES` | ثابت |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_ريكونستروكتيون_ميتاداتا_KEY_بريفيكس` | `dagster_fivetran.resources.FIVETRAN_RECONSTRUCTION_METADATA_KEY_PREFIX` | ثابت |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_سنابشوت_ENV_VAR_NAME` | `dagster_fivetran.resources.FIVETRAN_SNAPSHOT_ENV_VAR_NAME` | ثابت |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كونيكتور_PATH` | `dagster_fivetran.resources.FIVETRAN_CONNECTOR_PATH` | ثابت |
| `داجستير_فيفيتران_ريساورسيس_فيفيتران_كونيكتور_يندبوينت` | `dagster_fivetran.resources.FIVETRAN_CONNECTOR_ENDPOINT` | ثابت |
| `داجستير_فيفيتران_سينسور_بويلدير_MAIN_LOOP_مهلة_ثوانٍ` | `dagster_fivetran.sensor_builder.MAIN_LOOP_TIMEOUT_SECONDS` | ثابت |
| `داجستير_فيفيتران_سينسور_بويلدير_START_لوكباك_ثوانٍ` | `dagster_fivetran.sensor_builder.START_LOOKBACK_SECONDS` | ثابت |
| `داجستير_فيفيتران_سينسور_بويلدير_افتراضي_سينسور_GRPC_مهلة` | `dagster_fivetran.sensor_builder.DEFAULT_SENSOR_GRPC_TIMEOUT` | ثابت |
| `داجستير_فيفيتران_سينسور_بويلدير_افتراضي_فيفيتران_سينسور_ينتيرفال_ثوانٍ` | `dagster_fivetran.sensor_builder.DEFAULT_FIVETRAN_SENSOR_INTERVAL_SECONDS` | ثابت |
| `داجستير_فيفيتران_فيفيتران_يفينت_مكرر_TYPE_تشيكينج` | `dagster_fivetran.fivetran_event_iterator.TYPE_CHECKING` | ثابت |
| `داجستير_فيفيتران_فيفيتران_يفينت_مكرر_افتراضي_MAX_ثريدبول_وركيرس` | `dagster_fivetran.fivetran_event_iterator.DEFAULT_MAX_THREADPOOL_WORKERS` | ثابت |
| `داجستير_فيفيتران_كلي_فيفيتران_ريكونستروكتيون_ميتاداتا_KEY_بريفيكس` | `dagster_fivetran.cli.FIVETRAN_RECONSTRUCTION_METADATA_KEY_PREFIX` | ثابت |
| `داجستير_فيفيتران_كلي_فيفيتران_سنابشوت_ENV_VAR_NAME` | `dagster_fivetran.cli.FIVETRAN_SNAPSHOT_ENV_VAR_NAME` | ثابت |
| `داجستير_فيفيتران_كومبونينتس_وركسباك_كومبونينت_كومبونينت_داجستير_فيفيتران_ترانسلاتور_ميتاداتا_KEY` | `dagster_fivetran.components.workspace_component.component.DAGSTER_FIVETRAN_TRANSLATOR_METADATA_KEY` | ثابت |
| `داجستير_فيفيتران_كونستانتس_فيفيتران_ريكونستروكتيون_ميتاداتا_KEY_بريفيكس` | `dagster_fivetran.constants.FIVETRAN_RECONSTRUCTION_METADATA_KEY_PREFIX` | ثابت |
| `داجستير_فيفيتران_كونستانتس_فيفيتران_سنابشوت_ENV_VAR_NAME` | `dagster_fivetran.constants.FIVETRAN_SNAPSHOT_ENV_VAR_NAME` | ثابت |
| `داجستير_فيفيتران_ماناجيد_أنواع_ماناجيد_يليمينتس_ديبريكاتيون_MSG` | `dagster_fivetran.managed.types.MANAGED_ELEMENTS_DEPRECATION_MSG` | ثابت |
| `داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_فيفيتران_سيكريت_MASK` | `dagster_fivetran.managed.reconciliation.FIVETRAN_SECRET_MASK` | ثابت |
| `داجستير_فيفيتران_ماناجيد_ريكونسيلياتيون_ماناجيد_يليمينتس_ديبريكاتيون_MSG` | `dagster_fivetran.managed.reconciliation.MANAGED_ELEMENTS_DEPRECATION_MSG` | ثابت |
| `داجستير_فيفيتران_وبس_افتراضي_POLL_ينتيرفال` | `dagster_fivetran.ops.DEFAULT_POLL_INTERVAL` | ثابت |
| `داجستير_فيفيتران_وبس_كومبوت_KIND_TAG` | `dagster_fivetran.ops.COMPUTE_KIND_TAG` | ثابت |
| `داجستير_فيفيتران_وتيلس_TYPE_تشيكينج` | `dagster_fivetran.utils.TYPE_CHECKING` | ثابت |
| `داجستير_فيفيتران_وتيلس_داجستير_فيفيتران_ترانسلاتور_ميتاداتا_KEY` | `dagster_fivetran.utils.DAGSTER_FIVETRAN_TRANSLATOR_METADATA_KEY` | ثابت |
