// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

using System.Text.Json.Serialization;

public record NamingRecord(string URLValue, string Id, NamingRecordDetail Details);
public record NamingRecordDetail(string URLValue, string DisplayName);

public record ExplicitNamingRecord(
    [property: JsonPropertyName("url_value")] string URLValue,
    [property: JsonPropertyName("Id")] string Id,
    [property: JsonPropertyName("details")] ExplicitNamingRecordDetail Details);

public record ExplicitNamingRecordDetail(
    [property: JsonPropertyName("uri")] string URLValue,
    [property: JsonPropertyName("display_name")] string DisplayName);
