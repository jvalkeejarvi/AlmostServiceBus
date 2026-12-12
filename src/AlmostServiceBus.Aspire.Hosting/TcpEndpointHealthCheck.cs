using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using Aspire.Hosting.ApplicationModel;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace AlmostServiceBus.Aspire.Hosting;

/// <summary>
/// Health check that reports healthy once the endpoint answers the AMQP SASL handshake as the
/// emulator does, so <c>WaitFor</c> dependents start only once the emulator is serving AMQP.
/// The endpoint is resolved at check-time, so it works with Aspire's dynamically-allocated ports.
/// </summary>
internal sealed class TcpEndpointHealthCheck : IHealthCheck
{
    /// <summary>AMQP 1.0 SASL protocol header: <c>AMQP</c>, protocol id 3, version 1.0.0.</summary>
    private static readonly byte[] SaslProtocolHeader = [0x41, 0x4D, 0x51, 0x50, 0x03, 0x01, 0x00, 0x00];

    private static readonly byte[] MssbcbsMechanism = "MSSBCBS"u8.ToArray();

    private const uint MaxMechanismsFrameSize = 4096;

    private static readonly TimeSpan ProbeTimeout = TimeSpan.FromSeconds(5);

    private readonly Func<EndpointReference> _endpoint;

    public TcpEndpointHealthCheck(Func<EndpointReference> endpoint) => _endpoint = endpoint;

    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var endpoint = _endpoint();
        if (!endpoint.IsAllocated)
            return Task.FromResult(HealthCheckResult.Unhealthy("Service Bus endpoint is not allocated yet."));

        return ProbeAsync(endpoint.Port, ProbeTimeout, cancellationToken);
    }

    /// <summary>
    /// Sends the SASL header and expects it back, followed by a <c>sasl-mechanisms</c> frame offering
    /// <c>MSSBCBS</c>. Only Service Bus offers that mechanism, so another broker on the port (e.g.
    /// RabbitMQ on 5672) doesn't pass.
    /// </summary>
    internal static async Task<HealthCheckResult> ProbeAsync(int port, TimeSpan timeout, CancellationToken cancellationToken)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(timeout);
        var connected = false;
        try
        {
            using var client = new TcpClient();
            await client.ConnectAsync(IPAddress.Loopback, port, cts.Token);
            connected = true;
            var stream = client.GetStream();
            await stream.WriteAsync(SaslProtocolHeader, cts.Token);

            var header = new byte[SaslProtocolHeader.Length];
            await stream.ReadExactlyAsync(header, cts.Token);
            if (!header.AsSpan().SequenceEqual(SaslProtocolHeader))
                return NotTheEmulator(port, "did not answer with the AMQP SASL header");

            // Frame header: 4-byte big-endian size (header included), doff, type, channel.
            var frameHeader = new byte[8];
            await stream.ReadExactlyAsync(frameHeader, cts.Token);
            var frameSize = BinaryPrimitives.ReadUInt32BigEndian(frameHeader);
            if (frameSize <= 8 || frameSize > MaxMechanismsFrameSize)
                return NotTheEmulator(port, "sent an unexpected SASL frame");

            var body = new byte[frameSize - 8];
            await stream.ReadExactlyAsync(body, cts.Token);
            return body.AsSpan().IndexOf(MssbcbsMechanism) >= 0
                ? HealthCheckResult.Healthy()
                : NotTheEmulator(port, "speaks AMQP but does not offer the Service Bus SASL mechanism (MSSBCBS)");
        }
        catch (Exception ex) when (ex is OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            return connected
                ? NotTheEmulator(port, $"did not complete the AMQP SASL handshake within {timeout.TotalSeconds:0.#}s")
                : HealthCheckResult.Unhealthy($"Connecting to localhost:{port} timed out after {timeout.TotalSeconds:0.#}s.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return HealthCheckResult.Unhealthy($"Cannot speak AMQP to localhost:{port}.", ex);
        }
    }

    private static HealthCheckResult NotTheEmulator(int port, string what) =>
        HealthCheckResult.Unhealthy($"localhost:{port} accepted a connection but {what}. Is another process using the port?");
}
