using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Aspire.Hosting;
using AlmostServiceBus.Aspire.Hosting;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace AlmostServiceBus.Aspire.Tests;

public class TcpEndpointHealthCheckTests
{
    private static readonly TimeSpan ShortTimeout = TimeSpan.FromMilliseconds(500);

    [Fact]
    public async Task Unhealthy_when_nothing_listens()
    {
        var result = await TcpEndpointHealthCheck.ProbeAsync(GetFreePort(), ShortTimeout, CancellationToken.None);

        Assert.Equal(HealthStatus.Unhealthy, result.Status);
    }

    [Fact]
    public async Task Unhealthy_when_a_foreign_listener_accepts_but_stays_silent()
    {
        using var foreign = new TcpListener(IPAddress.Loopback, 0);
        foreign.Start();
        var port = ((IPEndPoint)foreign.LocalEndpoint).Port;

        var result = await TcpEndpointHealthCheck.ProbeAsync(port, ShortTimeout, CancellationToken.None);

        Assert.Equal(HealthStatus.Unhealthy, result.Status);
    }

    [Fact]
    public async Task Unhealthy_when_a_foreign_listener_answers_something_other_than_AMQP()
    {
        using var foreign = new TcpListener(IPAddress.Loopback, 0);
        foreign.Start();
        var port = ((IPEndPoint)foreign.LocalEndpoint).Port;
        _ = Task.Run(async () =>
        {
            using var peer = await foreign.AcceptTcpClientAsync();
            await peer.GetStream().WriteAsync("HTTP/1.1 400 Bad Request\r\n\r\n"u8.ToArray());
            await Task.Delay(TimeSpan.FromSeconds(2));
        });

        var result = await TcpEndpointHealthCheck.ProbeAsync(port, TimeSpan.FromSeconds(5), CancellationToken.None);

        Assert.Equal(HealthStatus.Unhealthy, result.Status);
    }

    [Fact]
    public async Task Unhealthy_when_an_AMQP_0_9_1_broker_holds_the_port()
    {
        // RabbitMQ 3.x answers any AMQP header with its own protocol header and closes.
        var port = StartFakeServer([0x41, 0x4D, 0x51, 0x50, 0x00, 0x00, 0x09, 0x01]);

        var result = await TcpEndpointHealthCheck.ProbeAsync(port, TimeSpan.FromSeconds(5), CancellationToken.None);

        Assert.Equal(HealthStatus.Unhealthy, result.Status);
    }

    [Fact]
    public async Task Unhealthy_when_an_AMQP_1_0_broker_without_MSSBCBS_holds_the_port()
    {
        // A SASL header, then a sasl-mechanisms frame offering only PLAIN and ANONYMOUS.
        byte[] mechanisms =
        [
            0x00, 0x53, 0x40,                                   // described type: sasl-mechanisms
            0xC0, 0x13, 0x01,                                   // list8, size 19, 1 field
            0xE0, 0x10, 0x02, 0xA3,                             // array8, size 16, 2 symbols
            0x05, (byte)'P', (byte)'L', (byte)'A', (byte)'I', (byte)'N',
            0x09, (byte)'A', (byte)'N', (byte)'O', (byte)'N', (byte)'Y', (byte)'M', (byte)'O', (byte)'U', (byte)'S',
        ];
        var frameSize = 8 + mechanisms.Length;
        byte[] reply =
        [
            0x41, 0x4D, 0x51, 0x50, 0x03, 0x01, 0x00, 0x00,
            0x00, 0x00, 0x00, (byte)frameSize, 0x02, 0x01, 0x00, 0x00,
            .. mechanisms,
        ];
        var port = StartFakeServer(reply);

        var result = await TcpEndpointHealthCheck.ProbeAsync(port, TimeSpan.FromSeconds(5), CancellationToken.None);

        Assert.Equal(HealthStatus.Unhealthy, result.Status);
    }

    [Fact]
    public async Task Healthy_against_a_running_Host()
    {
        var builder = DistributedApplication.CreateBuilder(Array.Empty<string>());
        var resource = builder.AddServiceBusEmulator("servicebus").Resource;
        var hostDll = Path.Combine(resource.WorkingDirectory, "AlmostServiceBus.Host.dll");
        var port = GetFreePort();

        var psi = new ProcessStartInfo("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        foreach (var arg in new[] { "exec", hostDll, "--Port", port.ToString(), "--DashboardPort", "0" })
            psi.ArgumentList.Add(arg);

        using var host = Process.Start(psi)!;
        try
        {
            var ready = new TaskCompletionSource();
            host.OutputDataReceived += (_, e) =>
            {
                if (e.Data?.Contains("press Ctrl+C to shut down") == true)
                    ready.TrySetResult();
            };
            host.ErrorDataReceived += (_, _) => { };
            host.BeginOutputReadLine();
            host.BeginErrorReadLine();
            await ready.Task.WaitAsync(TimeSpan.FromSeconds(60));

            var result = await TcpEndpointHealthCheck.ProbeAsync(port, TimeSpan.FromSeconds(5), CancellationToken.None);

            Assert.Equal(HealthStatus.Healthy, result.Status);
        }
        finally
        {
            if (!host.HasExited)
                host.Kill(entireProcessTree: true);
        }
    }

    /// <summary>Accepts one connection, reads the client's 8-byte header, writes <paramref name="reply"/>.</summary>
    private static int StartFakeServer(byte[] reply)
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        _ = Task.Run(async () =>
        {
            using (listener)
            using (var peer = await listener.AcceptTcpClientAsync())
            {
                var stream = peer.GetStream();
                await stream.ReadExactlyAsync(new byte[8]);
                await stream.WriteAsync(reply);
                await Task.Delay(TimeSpan.FromSeconds(2));
            }
        });
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static int GetFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
