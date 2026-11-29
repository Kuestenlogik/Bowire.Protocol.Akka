// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.RegularExpressions;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// The patterns every Akka filter takes, so the tap, the lifecycle stream and
/// whatever comes next read them the same way: <c>*</c> for any run of
/// characters, the whole value matched; a path with or without its address,
/// a type by its full or its simple name.
/// </summary>
internal static class Patterns
{
    /// <summary>The patterns given, without blanks and duplicates, trimmed.</summary>
    internal static string[] Clean(IEnumerable<string>? patterns) =>
        patterns is null ? [] : [.. patterns.Where(p => !string.IsNullOrWhiteSpace(p)).Select(p => p.Trim()).Distinct(StringComparer.Ordinal)];

    /// <summary>A pattern as a regex with a match timeout, so an odd value cannot stall the caller.</summary>
    internal static Regex Compile(string pattern) =>
        new("^" + Regex.Escape(pattern).Replace("\\*", ".*", StringComparison.Ordinal) + "$",
            RegexOptions.CultureInvariant, TimeSpan.FromMilliseconds(50));

    /// <summary>Whether <paramref name="path"/> matches one of the patterns, full or from its first slash on; true for none.</summary>
    internal static bool MatchesPath(Regex[] patterns, string path) =>
        patterns.Length == 0 || patterns.Any(p => p.IsMatch(path) || p.IsMatch(WithoutAddress(path)));

    /// <summary>Whether <paramref name="typeName"/> matches one of the patterns, full or simple name; true for none.</summary>
    internal static bool MatchesType(Regex[] patterns, string typeName) =>
        patterns.Length == 0 || patterns.Any(t => t.IsMatch(typeName) || t.IsMatch(SimpleName(typeName)));

    // akka://Harbor/user/dock-1 or akka.tcp://Harbor@host:port/user/dock-1 → /user/dock-1
    internal static string WithoutAddress(string path)
    {
        var scheme = path.IndexOf("://", StringComparison.Ordinal);
        if (scheme < 0) return path;
        var slash = path.IndexOf('/', scheme + 3);
        return slash < 0 ? path : path[slash..];
    }

    internal static string SimpleName(string typeName)
    {
        var cut = typeName.LastIndexOfAny(['.', '+']);
        return cut < 0 ? typeName : typeName[(cut + 1)..];
    }
}
