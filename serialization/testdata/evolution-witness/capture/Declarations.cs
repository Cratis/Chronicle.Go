// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

using Cratis.Chronicle.Events;
using Cratis.Chronicle.Events.Migrations;

[EventTypeGenerationFor<UnitsRecorded>(1)]
public record UnitsRecordedV1(string Label, int Units);

[EventType("cross-client-units-recorded", 2)]
public record UnitsRecorded(string Name, int Units, string Kind);

public sealed class UnitsRecordedMigration : EventTypeMigration<UnitsRecorded, UnitsRecordedV1>
{
    public override void Upcast(IEventMigrationBuilder<UnitsRecorded, UnitsRecordedV1> builder) =>
        builder.Properties(properties => properties
            .RenamedFrom(current => current.Name, previous => previous.Label)
            .DefaultValue(current => current.Kind, "legacy"));

    public override void Downcast(IEventMigrationBuilder<UnitsRecordedV1, UnitsRecorded> builder) =>
        builder.Properties(properties => properties.RenamedFrom(previous => previous.Label, current => current.Name));
}
