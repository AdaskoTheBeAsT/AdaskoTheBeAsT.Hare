using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;

namespace AdaskoTheBeAsT.Hare.Amqp091.Requests;

/// <summary>
/// A request with a result. The caller can stop waiting, but the request keeps its place in the queue until the reply
/// arrives, so later replies are not given to the wrong request.
/// </summary>
/// <typeparam name="TResult">The result type.</typeparam>
internal class PendingRequest<TResult> : PendingRequest
{
    private readonly TaskCompletionSource<TResult>
        _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly ReplyHandler<TResult> _onReply;
    private readonly Action<TResult>? _onLateReply;

    /// <summary>Creates a request.</summary>
    /// <param name="call">The method that was sent.</param>
    /// <param name="onReply">Reads the reply.</param>
    /// <param name="onLateReply">Undoes what the broker did when the caller stopped waiting before the reply.</param>
    public PendingRequest(
        MethodCall call,
        ReplyHandler<TResult> onReply,
        Action<TResult>? onLateReply = null)
        : base(call)
    {
        _onReply = onReply;
        _onLateReply = onLateReply;
    }

    public override void Complete(ref WireReader reader) => SetResult(_onReply(ref reader));

    public override void Fail(Exception error)
    {
        if (_completion.TrySetException(error))
        {
            // A request without a waiting caller must not be reported as an unobserved exception.
            _ = _completion.Task.Exception;
        }
    }

    public void SetResult(TResult result)
    {
        if (!_completion.TrySetResult(result))
        {
            _onLateReply?.Invoke(result);
        }
    }

    public async Task<TResult> WaitAsync(
        TimeSpan timeout,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        try
        {
            return await _completion.Task.WaitAsync(timeout, timeProvider, cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException exception) when (_completion.TrySetCanceled(CancellationToken.None))
        {
            var message = string.Create(
                CultureInfo.InvariantCulture,
                $"The broker did not answer {Call.Name} within {timeout.TotalSeconds:0.###} seconds.");
            throw new TimeoutException(message, exception);
        }
        catch (OperationCanceledException) when (!_completion.TrySetCanceled(CancellationToken.None))
        {
            // The reply won the race against the cancellation, so its result counts.
            return await _completion.Task.ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            return await _completion.Task.ConfigureAwait(false);
        }
    }
}
