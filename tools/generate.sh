#!/bin/sh
# Regenerates internal/googleapis from Google's published API definitions. Add a method or
# message below to make it available. Needs git, go, protoc, and `bproto` from Blood's
# repository, built at the version workspace.blood pins:
#
#   git clone --branch v0.0.28 https://github.com/anomalyco/blood && cd blood
#   blood build bproto.main -o /path/to/bproto
#
# Usage: BPROTO=/path/to/bproto tools/generate.sh
set -eu
cd "$(dirname "$0")/.."
out=$PWD/internal/googleapis
commit=376e6be375320fe2b5c3539e2de10752406fff4b # of github.com/googleapis/googleapis

data=google.bigtable.v2.Bigtable
admin=google.bigtable.admin.v2.BigtableTableAdmin
storage=google.storage.v2.Storage
spanner=google.spanner.v1.Spanner
databases=google.spanner.admin.database.v1.DatabaseAdmin
secrets=google.cloud.secretmanager.v1.SecretManagerService
topics=google.pubsub.v1.Publisher
subs=google.pubsub.v1.Subscriber
logs=google.logging.v2.LoggingServiceV2
sinks=google.logging.v2.ConfigServiceV2
metrics=google.logging.v2.MetricsServiceV2
valkey=google.cloud.memorystore.v1.Memorystore
names="
$data.ReadRows $data.SampleRowKeys $data.MutateRow $data.MutateRows
$data.CheckAndMutateRow $data.ReadModifyWriteRow google.bigtable.v2.FeatureFlags
$admin.CreateTable $admin.ListTables $admin.GetTable $admin.DeleteTable
$admin.ModifyColumnFamilies $admin.DropRowRange
$storage.CreateBucket $storage.GetBucket $storage.UpdateBucket $storage.DeleteBucket
$storage.ListBuckets $storage.GetObject $storage.UpdateObject $storage.DeleteObject
$storage.ListObjects $storage.ReadObject $storage.WriteObject $storage.StartResumableWrite
$storage.QueryWriteStatus $storage.RewriteObject $storage.ComposeObject $storage.MoveObject
$spanner.CreateSession $spanner.ExecuteSql $spanner.ExecuteStreamingSql $spanner.ExecuteBatchDml
$spanner.StreamingRead $spanner.BeginTransaction $spanner.Commit $spanner.Rollback
$databases.CreateDatabase $databases.ListDatabases $databases.GetDatabase $databases.DropDatabase
$databases.UpdateDatabaseDdl $databases.GetDatabaseDdl google.longrunning.Operations.GetOperation
$secrets.ListSecrets $secrets.CreateSecret $secrets.AddSecretVersion $secrets.GetSecret
$secrets.UpdateSecret $secrets.DeleteSecret $secrets.ListSecretVersions $secrets.GetSecretVersion
$secrets.AccessSecretVersion $secrets.DisableSecretVersion $secrets.EnableSecretVersion
$secrets.DestroySecretVersion
$topics.CreateTopic $topics.Publish $topics.GetTopic $topics.ListTopics $topics.DeleteTopic
$subs.CreateSubscription $subs.GetSubscription $subs.UpdateSubscription $subs.ListSubscriptions
$subs.DeleteSubscription $subs.ModifyAckDeadline $subs.Acknowledge $subs.StreamingPull $subs.Seek
$logs.WriteLogEntries $logs.ListLogEntries $logs.ListLogs $logs.DeleteLog
$sinks.ListSinks $sinks.GetSink $sinks.CreateSink $sinks.UpdateSink $sinks.DeleteSink
$metrics.ListLogMetrics $metrics.GetLogMetric $metrics.CreateLogMetric $metrics.UpdateLogMetric
$metrics.DeleteLogMetric
$valkey.ListInstances $valkey.GetInstance $valkey.CreateInstance $valkey.UpdateInstance
$valkey.DeleteInstance $valkey.GetCertificateAuthority $valkey.BackupInstance
$valkey.ListBackupCollections $valkey.ListBackups $valkey.GetBackup $valkey.DeleteBackup
$valkey.ExportBackup google.longrunning.Operations.CancelOperation
google.cloud.memorystore.v1.Instance:name,create_time,update_time,labels,state,uid,replica_count,authorization_mode,transit_encryption_mode,shard_count,node_type,persistence_config,engine_version,engine_configs,node_config,zone_distribution_config,deletion_protection_enabled,endpoints,mode,maintenance_policy,backup_collection,automated_backup_config,gcs_source,managed_backup_source
google.cloud.memorystore.v1.PscAutoConnection:port,ip_address,project_id,network,connection_type
google.cloud.memorystore.v1.Instance.ConnectionDetail:psc_auto_connection
google.cloud.memorystore.v1.MaintenancePolicy:weekly_maintenance_window
google.cloud.memorystore.v1.ZoneDistributionConfig:mode,zone,zones,active_zones
google.cloud.memorystore.v1.Backup:name,create_time,instance,total_size_bytes,expire_time,engine_version,node_type,replica_count,shard_count,backup_type,state
google.cloud.memorystore.v1.BackupCollection:name,instance,create_time,total_backup_size_bytes,total_backup_count,last_backup_time
"
files="
google/bigtable/v2/bigtable.proto google/bigtable/v2/feature_flags.proto
google/bigtable/admin/v2/bigtable_table_admin.proto
google/storage/v2/storage.proto
google/spanner/v1/spanner.proto google/spanner/admin/database/v1/spanner_database_admin.proto
google/longrunning/operations.proto
google/cloud/secretmanager/v1/service.proto google/pubsub/v1/pubsub.proto
google/logging/v2/logging.proto
google/logging/v2/logging_config.proto google/logging/v2/logging_metrics.proto
google/cloud/memorystore/v1/memorystore.proto
"

dir=$(cd "$(mktemp -d)" && pwd -P) # bproto refuses paths through symbolic links
trap 'rm -rf "$dir"' EXIT
git init -q "$dir/apis"
git -C "$dir/apis" fetch -q --depth 1 --filter=blob:none https://github.com/googleapis/googleapis.git "$commit"
git -C "$dir/apis" sparse-checkout set google/api google/bigtable google/cloud/memorystore/v1 google/cloud/secretmanager/v1 google/iam/v1 google/logging google/longrunning google/pubsub/v1 google/rpc google/spanner google/storage/v2 google/type
git -C "$dir/apis" -c advice.detachedHead=false checkout -q FETCH_HEAD
(cd "$dir/apis" && protoc --include_imports --descriptor_set_out="$dir/full.binpb" -I. $files)
(cd tools/protoslim && go run . "$dir/full.binpb" "$dir/slim.binpb" $names)
mkdir "$dir/out"
"${BPROTO:-bproto}" generate --out "$dir/out" --descriptor-set "$dir/slim.binpb"
rm -rf "$out/google" "$out/bproto.manifest"
cp -R "$dir/out/" "$out/"
