window.lifecycleSchemas = [
  {
    "table": "backend_events",
    "model": "BackendEvent",
    "fields": [
      {
        "name": "id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "event_type",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "session_id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "references": "sessions.id"
      },
      {
        "name": "dataflow_id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "runtime_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "watchdog_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "report_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "recovery_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "sequence",
        "type": "Integer",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "phase",
        "type": "String(32)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "comms",
        "type": "String(32)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "payload",
        "type": "JSON",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "received_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      }
    ],
    "constraints": [
      "UniqueConstraint('dataflow_id', 'sequence', name='uq_backend_events_dataflow_sequence')",
      "UniqueConstraint('report_id', name='uq_backend_events_report_id')",
      "Index('ix_backend_events_session_id_id', 'session_id', 'id')"
    ],
    "source": [
      "vue-dashboard/backend/app/models/backend_event.py",
      6
    ],
    "store": "backend-db"
  },
  {
    "table": "device_configs",
    "model": "DeviceConfig",
    "fields": [
      {
        "name": "id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "device_type",
        "type": "Enum(DeviceType, values_callable=_enum_values)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "hardware_id",
        "type": "String(255)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "port",
        "type": "String(255)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "parameters",
        "type": "JSON",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "dict"
      },
      {
        "name": "connection",
        "type": "JSON",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "dict"
      },
      {
        "name": "color",
        "type": "String(7)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "_random_color"
      },
      {
        "name": "nickname",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "source_template",
        "type": "String(1024)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "source_template_hash",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "source_template_history",
        "type": "String(1024)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "claim_state",
        "type": "Enum(DeviceClaimState, values_callable=_enum_values)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "DeviceClaimState.FREE"
      },
      {
        "name": "claimed_session_id",
        "type": "Integer",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "references": "sessions.id"
      },
      {
        "name": "claim_expires_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "created_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      },
      {
        "name": "updated_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)",
        "onupdate": "lambda: datetime.now(UTC)"
      }
    ],
    "constraints": [
      "UniqueConstraint('device_type', 'hardware_id', name='uq_device_configs_device_type_hardware_id')"
    ],
    "source": [
      "vue-dashboard/backend/app/models/device_config.py",
      16
    ],
    "store": "backend-db"
  },
  {
    "table": "device_registrations",
    "model": "DeviceRegistration",
    "fields": [
      {
        "name": "id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "device_type",
        "type": "Enum(DeviceType, values_callable=_enum_values)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "hardware_id",
        "type": "String(255)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "nickname",
        "type": "String(255)",
        "nullable": false,
        "primaryKey": false,
        "unique": true
      },
      {
        "name": "device_config_id",
        "type": "Integer",
        "nullable": true,
        "primaryKey": false,
        "unique": true,
        "references": "device_configs.id"
      },
      {
        "name": "created_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      },
      {
        "name": "updated_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)",
        "onupdate": "lambda: datetime.now(UTC)"
      }
    ],
    "constraints": [
      "UniqueConstraint('device_type', 'hardware_id', name='uq_device_registrations_device_type_hardware_id')"
    ],
    "source": [
      "vue-dashboard/backend/app/models/device_registration.py",
      11
    ],
    "store": "backend-db"
  },
  {
    "table": "device_seen",
    "model": "DeviceSeen",
    "fields": [
      {
        "name": "id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "physical_device_id",
        "type": "String(255)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "scan_id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "seen_at",
        "type": "DateTime(timezone=True)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      },
      {
        "name": "port",
        "type": "String(255)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "availability",
        "type": "String(16)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "display_label",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "warnings_json",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "raw_json",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      }
    ],
    "constraints": [],
    "source": [
      "vue-dashboard/backend/app/models/device_seen.py",
      6
    ],
    "store": "backend-db"
  },
  {
    "table": "experiments",
    "model": "Experiment",
    "fields": [
      {
        "name": "id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": true,
        "unique": false,
        "default": "lambda: uuid4().hex"
      },
      {
        "name": "name",
        "type": "String(255, collation='NOCASE')",
        "nullable": false,
        "primaryKey": false,
        "unique": true
      },
      {
        "name": "description",
        "type": "Text",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "archived_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "created_at",
        "type": "DateTime(timezone=True)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      },
      {
        "name": "updated_at",
        "type": "DateTime(timezone=True)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)",
        "onupdate": "lambda: datetime.now(UTC)"
      }
    ],
    "constraints": [],
    "source": [
      "vue-dashboard/backend/app/models/experiment.py",
      7
    ],
    "store": "backend-db"
  },
  {
    "table": "incidents",
    "model": "Incident",
    "fields": [
      {
        "name": "id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "incident_id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": true
      },
      {
        "name": "session_id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "references": "sessions.id"
      },
      {
        "name": "dataflow_id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "device_id",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "sink_id",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "runtime_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "operation_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "recovery_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "status",
        "type": "String(32)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "IncidentStatus.OPEN.value"
      },
      {
        "name": "reason",
        "type": "String(255)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "policy",
        "type": "String(32)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "details",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "opened_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      },
      {
        "name": "acknowledged_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "acknowledged_by",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "acknowledgement_note",
        "type": "Text",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "resolved_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "resolution",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      }
    ],
    "constraints": [],
    "source": [
      "vue-dashboard/backend/app/models/incident.py",
      7
    ],
    "store": "backend-db"
  },
  {
    "table": "operations",
    "model": "Operation",
    "fields": [
      {
        "name": "id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "operation_id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": true
      },
      {
        "name": "request_key",
        "type": "String(128)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "session_id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "references": "sessions.id"
      },
      {
        "name": "dataflow_id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "scope",
        "type": "Enum(OperationScope, values_callable=_enum_values)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "target_device_id",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "command",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "request_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "command_id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "watchdog_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "recovery_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "runtime_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "manifest_hash",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "state",
        "type": "Enum(OperationState, values_callable=_enum_values)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "OperationState.QUEUED"
      },
      {
        "name": "queued_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      },
      {
        "name": "claimed_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "dispatched_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "running_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "verifying_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "finished_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "error_code",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "error_message",
        "type": "String(1024)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "details",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "resolved_by",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "resolved_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "resolution_note",
        "type": "String(1024)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "created_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      },
      {
        "name": "updated_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)",
        "onupdate": "lambda: datetime.now(UTC)"
      }
    ],
    "constraints": [
      "UniqueConstraint('dataflow_id', 'request_key', name='uq_operations_dataflow_request_key')"
    ],
    "source": [
      "vue-dashboard/backend/app/models/operation.py",
      11
    ],
    "store": "backend-db"
  },
  {
    "table": "output_files",
    "model": "OutputFile",
    "fields": [
      {
        "name": "id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "output_id",
        "type": "String(36)",
        "nullable": false,
        "primaryKey": false,
        "unique": true
      },
      {
        "name": "logical_sink_id",
        "type": "String(36)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "segment_index",
        "type": "Integer",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "0"
      },
      {
        "name": "previous_output_id",
        "type": "String(36)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "final_output_id",
        "type": "String(36)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "session_id",
        "type": "Integer",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "references": "sessions.id"
      },
      {
        "name": "dataflow_id",
        "type": "String(255)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "device_id",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "sink_id",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "sink_type",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "path",
        "type": "String(1024)",
        "nullable": false,
        "primaryKey": false,
        "unique": true
      },
      {
        "name": "schema_hash",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "status",
        "type": "String(16)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "'open'"
      },
      {
        "name": "acquisition_state",
        "type": "String(16)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "'open'"
      },
      {
        "name": "artifact_state",
        "type": "String(16)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "'not_required'"
      },
      {
        "name": "termination_reason",
        "type": "String(32)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "delivery_state",
        "type": "String(16)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "byte_offset",
        "type": "Integer",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "0"
      },
      {
        "name": "row_offset",
        "type": "Integer",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "0"
      },
      {
        "name": "byte_loss",
        "type": "Integer",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "0"
      },
      {
        "name": "sample_loss",
        "type": "Integer",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "0"
      },
      {
        "name": "finalization_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "finalizer_fence_token",
        "type": "BigInteger",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "finalized_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "created_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      }
    ],
    "constraints": [
      "UniqueConstraint('logical_sink_id', 'segment_index', name='uq_output_files_logical_segment')",
      "UniqueConstraint('logical_sink_id', 'path', name='uq_output_files_logical_path')",
      "CheckConstraint('previous_output_id IS NULL OR previous_output_id <> output_id', name='ck_output_files_no_self_predecessor')"
    ],
    "source": [
      "vue-dashboard/backend/app/models/output_file.py",
      6
    ],
    "store": "backend-db"
  },
  {
    "table": "recovery_gaps",
    "model": "RecoveryGap",
    "fields": [
      {
        "name": "id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "gap_id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": true
      },
      {
        "name": "incident_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "references": "incidents.incident_id"
      },
      {
        "name": "session_id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "references": "sessions.id"
      },
      {
        "name": "dataflow_id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "device_id",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "sink_id",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "operation_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "recovery_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "previous_segment_id",
        "type": "String(128)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "next_segment_id",
        "type": "String(128)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "boundary_kind",
        "type": "String(32)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "boundary_version",
        "type": "Integer",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "output_id",
        "type": "String(36)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "previous_output_id",
        "type": "String(36)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "next_output_id",
        "type": "String(36)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "pre_offset",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "post_offset",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "boundary_payload",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "reason",
        "type": "String(255)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "policy",
        "type": "String(32)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "confidence",
        "type": "String(32)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "GapConfidence.UNCERTAIN.value"
      },
      {
        "name": "gap_start",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "gap_end",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "details",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "created_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      }
    ],
    "constraints": [],
    "source": [
      "vue-dashboard/backend/app/models/recovery_gap.py",
      7
    ],
    "store": "backend-db"
  },
  {
    "table": "runtime_manifests",
    "model": "RuntimeManifest",
    "fields": [
      {
        "name": "id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "hash",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": true
      },
      {
        "name": "schema_version",
        "type": "String(8)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "session_id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "references": "sessions.id"
      },
      {
        "name": "content",
        "type": "JSON",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      }
    ],
    "constraints": [],
    "source": [
      "vue-dashboard/backend/app/models/runtime_manifest.py",
      4
    ],
    "store": "backend-db"
  },
  {
    "table": "runtime_ownerships",
    "model": "RuntimeOwnership",
    "fields": [
      {
        "name": "id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "runtime_id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": true
      },
      {
        "name": "session_id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "references": "sessions.id"
      },
      {
        "name": "dataflow_id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "manifest_hash",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "pid",
        "type": "Integer",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "port",
        "type": "Integer",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "token",
        "type": "String(128)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "state",
        "type": "Enum(RuntimeOwnershipState, values_callable=_enum_values)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "RuntimeOwnershipState.STARTING"
      },
      {
        "name": "started_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      },
      {
        "name": "last_seen_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "adopted_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "stopped_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "details",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "watchdog_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "watchdog_token_hash",
        "type": "String(128)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "watchdog_pid",
        "type": "Integer",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "watchdog_control_port",
        "type": "Integer",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "watchdog_state",
        "type": "Enum(WatchdogProcessState, values_callable=_enum_values)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "watchdog_outbox_path",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "watchdog_last_seen_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "watchdog_adopted_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "watchdog_exit_details",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      }
    ],
    "constraints": [],
    "source": [
      "vue-dashboard/backend/app/models/runtime_ownership.py",
      11
    ],
    "store": "backend-db"
  },
  {
    "table": "sessions",
    "model": "Session",
    "fields": [
      {
        "name": "id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "name",
        "type": "String(255)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "status",
        "type": "Enum(SessionStatus)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "SessionStatus.PREPARING"
      },
      {
        "name": "policy",
        "type": "Enum(PolicyMode)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "experiment_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "references": "experiments.id"
      },
      {
        "name": "notes",
        "type": "Text",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "duration_seconds",
        "type": "Integer",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "started_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "ended_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "schedule",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "scheduled_for",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "schedule_claim_token",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "schedule_claim_expires_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "cancellation_details",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "cancelled_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "device_flows",
        "type": "JSON",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "list"
      },
      {
        "name": "command_in_flight",
        "type": "Boolean",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "False"
      },
      {
        "name": "command_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "dataflow_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "watchdog_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "runtime_port",
        "type": "Integer",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "runtime_token",
        "type": "String(128)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "source_template_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "source_template_name",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "source_template_ref",
        "type": "String(1024)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "source_template_hash",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "source_template_snapshot",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "creation_request_key",
        "type": "String(128)",
        "nullable": true,
        "primaryKey": false,
        "unique": true
      },
      {
        "name": "creation_request_fingerprint",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "created_at",
        "type": "DateTime(timezone=True)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      }
    ],
    "constraints": [
      "Index('ix_sessions_source_template_history', 'source_template_id', 'created_at', 'id')",
      "Index('ix_sessions_status_scheduled_for', 'status', 'scheduled_for')"
    ],
    "source": [
      "vue-dashboard/backend/app/models/session.py",
      7
    ],
    "store": "backend-db"
  },
  {
    "table": "session_activity_entries",
    "model": "SessionActivityEntry",
    "fields": [
      {
        "name": "id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "activity_id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": true
      },
      {
        "name": "session_id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "references": "sessions.id"
      },
      {
        "name": "dataflow_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "kind",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "category",
        "type": "String(32)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "severity",
        "type": "String(16)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "title",
        "type": "String(160)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "summary",
        "type": "String(1024)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "source_type",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "source_id",
        "type": "String(128)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "operation_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "incident_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "gap_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "command_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "recovery_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "details",
        "type": "JSON",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "occurred_at",
        "type": "DateTime(timezone=True)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      },
      {
        "name": "created_at",
        "type": "DateTime(timezone=True)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      }
    ],
    "constraints": [
      "UniqueConstraint('session_id', 'source_type', 'source_id', 'kind', name='uq_session_activity_session_source_kind')",
      "Index('ix_session_activity_session_occurred', 'session_id', 'occurred_at', 'id')"
    ],
    "source": [
      "vue-dashboard/backend/app/models/session_activity_entry.py",
      6
    ],
    "store": "backend-db"
  },
  {
    "table": "session_notes",
    "model": "SessionNote",
    "fields": [
      {
        "name": "id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "session_id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "references": "sessions.id"
      },
      {
        "name": "body",
        "type": "Text",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "show_timestamp",
        "type": "Boolean",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "False"
      },
      {
        "name": "created_at",
        "type": "DateTime(timezone=True)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      },
      {
        "name": "updated_at",
        "type": "DateTime(timezone=True)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      }
    ],
    "constraints": [
      "Index('ix_session_notes_session_created', 'session_id', 'created_at', 'id')"
    ],
    "source": [
      "vue-dashboard/backend/app/models/session_note.py",
      6
    ],
    "store": "backend-db"
  },
  {
    "table": "session_templates",
    "model": "SessionTemplate",
    "fields": [
      {
        "name": "template_id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "relative_path",
        "type": "String(1024)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "registered_hash",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "observed_hash",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "filesystem_identity",
        "type": "String(255)",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "lifecycle_state",
        "type": "String(32)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "'PENDING'"
      },
      {
        "name": "integrity_state",
        "type": "String(32)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "'UNKNOWN'"
      },
      {
        "name": "lineage_parent_id",
        "type": "String(64)",
        "nullable": true,
        "primaryKey": false,
        "unique": false,
        "references": "session_templates.template_id"
      },
      {
        "name": "created_at",
        "type": "DateTime(timezone=True)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      },
      {
        "name": "updated_at",
        "type": "DateTime(timezone=True)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)",
        "onupdate": "lambda: datetime.now(UTC)"
      }
    ],
    "constraints": [
      "CheckConstraint(\"lifecycle_state IN ('PENDING', 'ACTIVE', 'ARCHIVED', 'REPLACED')\", name='ck_session_templates_lifecycle_state')",
      "CheckConstraint(\"integrity_state IN ('UNKNOWN', 'MATCHED', 'CHANGED', 'MISSING', 'INVALID')\", name='ck_session_templates_integrity_state')",
      "Index('uq_session_templates_current_path', 'relative_path', unique=True, sqlite_where=text(\"lifecycle_state != 'REPLACED'\"))",
      "Index('uq_session_templates_current_hash', 'registered_hash', unique=True, sqlite_where=text(\"lifecycle_state != 'REPLACED'\"))"
    ],
    "source": [
      "vue-dashboard/backend/app/models/session_template.py",
      10
    ],
    "store": "backend-db"
  },
  {
    "table": "session_template_dependencies",
    "model": "SessionTemplateDependency",
    "fields": [
      {
        "name": "id",
        "type": "Integer",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "template_id",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "references": "session_templates.template_id"
      },
      {
        "name": "relative_path",
        "type": "String(1024)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "resolved_hash",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "fingerprint",
        "type": "String(64)",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "resolved_at",
        "type": "DateTime(timezone=True)",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "default": "lambda: datetime.now(UTC)"
      }
    ],
    "constraints": [],
    "source": [
      "vue-dashboard/backend/app/models/session_template.py",
      75
    ],
    "store": "backend-db"
  },
  {
    "table": "outbox_reports",
    "model": "outbox_reports",
    "fields": [
      {
        "name": "id",
        "type": "INTEGER",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "report_id",
        "type": "TEXT",
        "nullable": false,
        "primaryKey": false,
        "unique": true
      },
      {
        "name": "dataflow_id",
        "type": "TEXT",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "runtime_id",
        "type": "TEXT",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "watchdog_id",
        "type": "TEXT",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "manifest_hash",
        "type": "TEXT",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "event_type",
        "type": "TEXT",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "payload",
        "type": "TEXT",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "enqueued_at",
        "type": "TEXT",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "server_default": "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')"
      },
      {
        "name": "delivered_at",
        "type": "TEXT",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      }
    ],
    "constraints": [
      "CREATE TABLE outbox_reports (\n    id INTEGER PRIMARY KEY AUTOINCREMENT,\n    report_id TEXT NOT NULL UNIQUE,\n    dataflow_id TEXT NOT NULL,\n    runtime_id TEXT NOT NULL,\n    watchdog_id TEXT NOT NULL,\n    manifest_hash TEXT NOT NULL,\n    event_type TEXT NOT NULL,\n    payload TEXT NOT NULL,\n    enqueued_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),\n    delivered_at TEXT\n)"
    ],
    "source": [
      "vue-dashboard/backend/app/watchdog_process/outbox.py",
      38
    ],
    "store": "telemetry-db"
  },
  {
    "table": "sink_delivery_records",
    "model": "sink_delivery_records",
    "fields": [
      {
        "name": "id",
        "type": "INTEGER",
        "nullable": false,
        "primaryKey": true,
        "unique": false
      },
      {
        "name": "sink_key",
        "type": "TEXT",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "idempotency_key",
        "type": "TEXT",
        "nullable": false,
        "primaryKey": false,
        "unique": true
      },
      {
        "name": "payload",
        "type": "BLOB",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "byte_size",
        "type": "INTEGER",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "sample_count",
        "type": "INTEGER",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "server_default": "0"
      },
      {
        "name": "record_time",
        "type": "REAL",
        "nullable": false,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "enqueued_at",
        "type": "TEXT",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "server_default": "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')"
      },
      {
        "name": "delivered_at",
        "type": "TEXT",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      }
    ],
    "constraints": [
      "CREATE TABLE sink_delivery_records (\n    id INTEGER PRIMARY KEY AUTOINCREMENT,\n    sink_key TEXT NOT NULL,\n    idempotency_key TEXT NOT NULL UNIQUE,\n    payload BLOB NOT NULL,\n    byte_size INTEGER NOT NULL,\n    sample_count INTEGER NOT NULL DEFAULT 0,\n    record_time REAL NOT NULL,\n    enqueued_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),\n    delivered_at TEXT\n)"
    ],
    "source": [
      "vue-dashboard/backend/app/watchdog_process/sink_delivery_outbox.py",
      54
    ],
    "store": "delivery-db"
  },
  {
    "table": "sink_delivery_loss",
    "model": "sink_delivery_loss",
    "fields": [
      {
        "name": "sink_key",
        "type": "TEXT",
        "nullable": true,
        "primaryKey": true,
        "unique": true
      },
      {
        "name": "lost_records",
        "type": "INTEGER",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "server_default": "0"
      },
      {
        "name": "lost_bytes",
        "type": "INTEGER",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "server_default": "0"
      },
      {
        "name": "lost_samples",
        "type": "INTEGER",
        "nullable": false,
        "primaryKey": false,
        "unique": false,
        "server_default": "0"
      },
      {
        "name": "lost_time_start",
        "type": "REAL",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "lost_time_end",
        "type": "REAL",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      },
      {
        "name": "updated_at",
        "type": "TEXT",
        "nullable": true,
        "primaryKey": false,
        "unique": false
      }
    ],
    "constraints": [
      "CREATE TABLE sink_delivery_loss (\n    sink_key TEXT PRIMARY KEY,\n    lost_records INTEGER NOT NULL DEFAULT 0,\n    lost_bytes INTEGER NOT NULL DEFAULT 0,\n    lost_samples INTEGER NOT NULL DEFAULT 0,\n    lost_time_start REAL,\n    lost_time_end REAL,\n    updated_at TEXT\n)"
    ],
    "source": [
      "vue-dashboard/backend/app/watchdog_process/sink_delivery_outbox.py",
      54
    ],
    "store": "delivery-db"
  },
  {
    "table": "configured measurement",
    "model": "Influx sample point",
    "store": "influx-db",
    "source": [
      "vue-dashboard/backend/app/output/influx_sink.py",
      629
    ],
    "constraints": [],
    "fields": [
      {
        "name": "measurement",
        "type": "Configured measurement name"
      },
      {
        "name": "channel",
        "type": "String tag"
      },
      {
        "name": "name",
        "type": "Device name tag"
      },
      {
        "name": "value",
        "type": "Floating-point field"
      },
      {
        "name": "timestamp",
        "type": "Integer timestamp in line protocol"
      }
    ]
  },
  {
    "table": "configured measurement table",
    "model": "Quest sample row",
    "store": "quest-db",
    "source": [
      "vue-dashboard/backend/app/output/quest_sink.py",
      128
    ],
    "constraints": [
      "TIMESTAMP(timestamp) PARTITION BY DAY WAL",
      "DEDUP UPSERT KEYS(timestamp, acquisition_id, sink_id, channel)"
    ],
    "fields": [
      {
        "name": "timestamp",
        "type": "TIMESTAMP"
      },
      {
        "name": "acquisition_id",
        "type": "SYMBOL"
      },
      {
        "name": "sink_id",
        "type": "SYMBOL"
      },
      {
        "name": "channel",
        "type": "SYMBOL"
      },
      {
        "name": "name",
        "type": "SYMBOL"
      },
      {
        "name": "value",
        "type": "DOUBLE"
      }
    ]
  }
];
